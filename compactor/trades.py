"""
Trade recovery: make each compacted day's trade history complete and Kalshi-timestamped.

The recorder can miss trade messages (dropped or lagged WebSocket messages), and files written
before 2026-12-05 have only our receive time. Kalshi's public REST trade history
(/markets/trades) lists every trade with its trade_id and Kalshi's own created_time, so after a
day is compacted we, for every game of that day (all its events: winner, spread, totals ...):

  * fetch all trades of the game's markets within the sports day (5am CT -> 5am CT)
  * fill `kalshi_ts` (Kalshi's time) on the trades we recorded, matched by trade_id
  * append trades we never received, with source="rest" and ts (our receive time) null
  * keep any recorded trade REST doesn't list (counted as missing_from_rest; should be 0)
  * re-upload the game's trade history file sorted by Kalshi time, and check the row count

The `source` column says where each row came from: "ws" (recorded live) or "rest" (recovered).
A marker  kalshi/history/_manifests/sport=S/channel=trade_recovery/date=D.json  records the
counts; days with a marker are skipped, and rerunning a day is harmless (nothing to add twice).
The REST endpoint is public: the compactor still needs no Kalshi keys.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from compactor.compact import (HISTORY, LOCAL_TZ, DAY_ROLLOVER, TS_TYPE, _exists, _list, _read_table,
                               game_of, history_key, typed, with_optional)

log = logging.getLogger("compactor.trades")

API = "https://api.elections.kalshi.com/trade-api/v2"
MIN_INTERVAL_S = 0.12          # ~8 requests/s, well under Kalshi's public limits

TRADE_FIELDS = [("ts", TS_TYPE), ("market_ticker", pa.string()), ("trade_id", pa.string()),
                ("yes_price", pa.float64()), ("no_price", pa.float64()), ("count", pa.float64()),
                ("taker_side", pa.string()), ("kalshi_ts", TS_TYPE), ("sid", pa.int64()), ("seq", pa.int64()),
                ("event_ticker", pa.string()), ("source", pa.string())]


def recovery_key(sport, date):
    return f"{HISTORY}/_manifests/sport={sport}/channel=trade_recovery/date={date}.json"


def day_window(date: str) -> tuple[int, int]:
    """Unix seconds [start, end) of a sports day: 5am CT to 5am CT."""
    start = datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=LOCAL_TZ) + DAY_ROLLOVER
    return int(start.timestamp()), int((start + timedelta(days=1)).timestamp())


class Rest:
    """Minimal throttled client for Kalshi's public REST API, with retries."""

    def __init__(self, base=API, min_interval=MIN_INTERVAL_S):
        self.base, self.min_interval, self._last, self.calls = base, min_interval, 0.0, 0

    def get(self, path, params):
        url = f"{self.base}{path}?{urllib.parse.urlencode(params)}"
        for attempt in range(6):
            wait = self._last + self.min_interval - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()
            self.calls += 1
            try:
                with urllib.request.urlopen(url, timeout=30) as r:
                    return json.loads(r.read())
            except urllib.error.HTTPError as e:
                if e.code not in (429, 500, 502, 503, 504):
                    raise
            except (urllib.error.URLError, TimeoutError):
                pass
            time.sleep(min(2 ** attempt, 30))
        raise RuntimeError(f"Kalshi REST failed repeatedly: {path} {params}")

    def pages(self, path, params, key):
        cursor = None
        while True:
            r = self.get(path, {**params, "limit": 1000, **({"cursor": cursor} if cursor else {})})
            yield from r.get(key, [])
            cursor = r.get("cursor")
            if not cursor:
                return

    def event_markets(self, event):
        return [m for m in self.pages("/markets", {"event_ticker": event}, "markets")]

    def trades(self, ticker, min_ts, max_ts):
        return list(self.pages("/markets/trades", {"ticker": ticker, "min_ts": min_ts, "max_ts": max_ts}, "trades"))


def _rest_table(trades: list[dict], schema: pa.Schema) -> pa.Table:
    """REST trades -> rows in the history schema (receive time and seq unknown)."""
    n = len(trades)
    cols = {
        "market_ticker": pa.array([t["ticker"] for t in trades], pa.string()),
        "trade_id": pa.array([t["trade_id"] for t in trades], pa.string()),
        "yes_price": pa.array([float(t["yes_price_dollars"]) for t in trades], pa.float64()),
        "no_price": pa.array([float(t["no_price_dollars"]) for t in trades], pa.float64()),
        "count": pa.array([float(t["count_fp"]) for t in trades], pa.float64()),
        "taker_side": pa.array([t.get("taker_side", "") for t in trades], pa.string()),
        "kalshi_ts": pc.cast(pa.array([t["created_time"] for t in trades], pa.string()), TS_TYPE),
        "event_ticker": pa.array([t["ticker"].rsplit("-", 1)[0] for t in trades], pa.string()),
        "source": pa.array(["rest"] * n, pa.string()),
    }
    return pa.Table.from_arrays([cols[f.name] if f.name in cols else pa.nulls(n, f.type) for f in schema],
                                schema=schema)


def recover_game(s3, bucket, rest: Rest, sport, game, events, date, dry_run=False) -> dict:
    start, end = day_window(date)
    markets = [m for ev in events for m in rest.event_markets(ev) if float(m.get("volume_fp") or 0) > 0]
    remote = {}
    for m in markets:
        for t in rest.trades(m["ticker"], start, end - 1):
            remote[t["trade_id"]] = t
    key = history_key("trade", sport, date, game)
    have = _exists(s3, bucket, key)
    had_source = False
    if have:
        cur = with_optional(typed(_read_table(s3, bucket, key)))
        had_source = "source" in cur.column_names
        if not had_source:
            cur = cur.append_column("source", pa.array(["ws"] * cur.num_rows, pa.string()))
        for name, typ in TRADE_FIELDS:                       # e.g. sid/seq on old files
            if name not in cur.column_names:
                cur = cur.append_column(pa.field(name, typ), pa.nulls(cur.num_rows, typ))
    else:
        cur = pa.Table.from_arrays([pa.nulls(0, t) for _, t in TRADE_FIELDS],
                                   schema=pa.schema([pa.field(n, t) for n, t in TRADE_FIELDS]))
    ids = cur["trade_id"].to_pylist()
    have_ids = set(ids)
    # Kalshi time for recorded trades (keep any value already there)
    rest_time = pc.cast(pa.array([remote[i]["created_time"] if i in remote else None for i in ids], pa.string()),
                        TS_TYPE)
    filled = int(pc.sum(pc.and_(pc.is_null(cur["kalshi_ts"]), pc.is_valid(rest_time))).as_py() or 0)
    cur = cur.set_column(cur.schema.get_field_index("kalshi_ts"), "kalshi_ts",
                         pc.coalesce(cur["kalshi_ts"], rest_time))
    new = [t for i, t in remote.items() if i not in have_ids]
    stats = {"recorded": len(ids), "rest": len(remote), "added": len(new), "kalshi_ts_filled": filled,
             "missing_from_rest": len(have_ids - set(remote)), "markets": len(markets)}
    if not new and not filled and (had_source or not have):
        stats["status"] = "unchanged"
        return stats
    out = pa.concat_tables([cur, _rest_table(new, cur.schema)]) if new else cur
    out = out.take(pc.sort_indices(out, sort_keys=[("kalshi_ts", "ascending"), ("ts", "ascending")],
                                   null_placement="at_end"))
    if out.num_rows != len(ids) + len(new):
        raise RuntimeError(f"{game}: row count mismatch")
    stats["status"] = "dry run" if dry_run else "rewritten"
    if dry_run or out.num_rows == 0:
        return stats
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "part-0.parquet")
        pq.write_table(out, path, compression="zstd")
        if pq.read_metadata(path).num_rows != out.num_rows:
            raise RuntimeError(f"{game}: local file row count mismatch")
        s3.upload_file(path, bucket, key)
        if s3.head_object(Bucket=bucket, Key=key)["ContentLength"] != os.path.getsize(path):
            raise RuntimeError(f"{key}: uploaded size mismatch")
    return stats


def day_games(s3, bucket, sport, date) -> dict[str, list[str]]:
    """game -> its event tickers, for every game with any compacted data this sport/day (manifests)."""
    events = set()
    for k in _list(s3, bucket, f"{HISTORY}/_manifests/sport={sport}/"):
        if k.endswith(f"/date={date}.json") and "/channel=trade_recovery/" not in k:
            events |= set(json.loads(s3.get_object(Bucket=bucket, Key=k)["Body"].read()).get("events", {}))
    games: dict[str, list[str]] = {}
    for ev in sorted(events):
        games.setdefault(game_of(ev), []).append(ev)
    return games


def recover_day(s3, bucket, sport, date, rest: Rest | None = None, dry_run=False) -> dict:
    rest = rest or Rest()
    rkey = recovery_key(sport, date)
    if _exists(s3, bucket, rkey):
        return {"status": "already recovered"}
    per_game, failures = {}, []
    for game, events in day_games(s3, bucket, sport, date).items():
        try:
            per_game[game] = recover_game(s3, bucket, rest, sport, game, events, date, dry_run=dry_run)
        except Exception as e:  # noqa: BLE001 - one game must not block the rest
            log.error("trade recovery %s/%s/%s FAILED: %s", sport, game, date, e)
            failures.append(f"{sport}/{game}/{date}: {e}")
    tot = {k: sum(s.get(k, 0) for s in per_game.values())
           for k in ("recorded", "rest", "added", "kalshi_ts_filled", "missing_from_rest")}
    if not failures and not dry_run:
        s3.put_object(Bucket=bucket, Key=rkey, ContentType="application/json", Body=json.dumps(
            {"sport": sport, "date": date, "created": datetime.now(timezone.utc).isoformat(),
             "totals": tot, "games": per_game}).encode())
    return {"status": "failed" if failures else ("dry run" if dry_run else "recovered"),
            "games": len(per_game), **tot, "failures": failures, "rest_calls": rest.calls}


def recover_all(s3, bucket, before: str, dry_run=False) -> dict:
    """Recover every compacted (sport, day) before `before` that has no recovery marker yet."""
    days = set()
    for k in _list(s3, bucket, f"{HISTORY}/_manifests/"):
        parts = dict(p.split("=", 1) for p in k[len(HISTORY) + 1:].split("/") if "=" in p)
        if "sport" in parts and "date" in parts and parts.get("channel") != "trade_recovery":
            d = parts["date"].removesuffix(".json")
            if d < before:
                days.add((parts["sport"], d))
    rest = Rest()
    failures, results = [], {}
    for sport, date in sorted(days):
        if _exists(s3, bucket, recovery_key(sport, date)):
            continue
        t0 = time.time()
        r = recover_day(s3, bucket, sport, date, rest, dry_run)
        results[f"{sport}/{date}"] = r
        failures += r.get("failures", [])
        log.info("trade recovery %s/%s: %s — %d games, %d recorded, %d from REST, %d added, "
                 "%d Kalshi times filled, %d missing from REST (%.0fs, %d REST calls so far)",
                 sport, date, r["status"], r.get("games", 0), r.get("recorded", 0), r.get("rest", 0),
                 r.get("added", 0), r.get("kalshi_ts_filled", 0), r.get("missing_from_rest", 0),
                 time.time() - t0, rest.calls)
    return {"days": len(results), "failures": failures}
