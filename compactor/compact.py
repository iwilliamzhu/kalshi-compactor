"""
Streaming compaction of kalshi-recorder live files into per-game history files.

  source  kalshi/live/sport=S/channel=C/date=D/{epoch_ms}.parquet                one file per sport/channel/flush
  target  kalshi/history/sport=S/channel=C/date=D/game=G/part-0.parquet          one file per channel/game/day
  record  kalshi/history/_manifests/sport=S/channel=C/date=D.json                what went into a group's files

date = US sports day in Central time (rolls over at 5am CT), as written by the recorder.
game = the event ticker without its series, e.g. 26DEC05BOSDET: one file holds every series of
       that game (game winner, spread, total, team totals); market_ticker / event_ticker say which.
Sport, then channel, so cross-game studies (one channel over many games/days) list only what they need.

Memory stays bounded however big a day is: source files are read one at a time, typed with
pyarrow, split by game, and appended to one local ParquetWriter per game. Finished game
files are uploaded, checked against their Parquet metadata, and recorded in a manifest
(rows per game and per event).

Safety:
  * strict typing: any non-empty value that doesn't parse aborts the group before upload/delete
  * row counts must add up: rows read from sources == rows written across the group's game files
  * a group with a manifest is done: re-runs never rebuild it (no duplicates); they only finish
    deleting its listed sources (if delete is on). Sources not in the manifest are left alone.
  * a group without a manifest is rebuilt from scratch (overwrites any partial history)
  * sources are deleted only when delete=True, and only after the manifest is written
"""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

log = logging.getLogger("compactor")

LIVE = "kalshi/live/"
HISTORY = "kalshi/history"
LOCAL_TZ = ZoneInfo("America/Chicago")
DAY_ROLLOVER = timedelta(hours=5)

FLOAT_COLS = {"price", "quantity", "delta", "yes_price", "no_price", "count", "remaining_count",
              "yes_bid_dollars", "yes_ask_dollars", "price_dollars", "volume_fp", "open_interest_fp"}
INT_COLS = {"clock", "sid", "seq", "expected_seq", "got_seq"}
TIME_COLS = {"ts", "kalshi_ts"}
TS_TYPE = pa.timestamp("us", tz="UTC")

# Columns the recorder added on 2026-12-05 (Kalshi time on every channel, subscription sequence
# numbers). Files written before then lack them; they're added as nulls so a day that spans the
# upgrade still compacts. Any other new column is still refused.
OPTIONAL_COLS = {"kalshi_ts": TS_TYPE, "sid": pa.int64(), "seq": pa.int64()}

ROW_GROUP_ROWS = 100_000      # flush a game's buffer to its file at this many rows
MAX_BUFFERED_ROWS = 300_000   # flush everything if total buffered rows exceed this
_PART = re.compile(r"(\w+)=([^/]+)")


def sports_day(now: datetime | None = None) -> str:
    now = now or datetime.now(timezone.utc)
    return (now.astimezone(LOCAL_TZ) - DAY_ROLLOVER).strftime("%Y-%m-%d")


def history_key(channel, sport, date, game):
    return f"{HISTORY}/sport={sport}/channel={channel}/date={date}/game={game}/part-0.parquet"


def manifest_key(channel, sport, date):
    return f"{HISTORY}/_manifests/sport={sport}/channel={channel}/date={date}.json"


def game_of(event: str) -> str:
    """KXNBASPREAD-26DEC05BOSDET -> 26DEC05BOSDET (event ticker without its series)."""
    return event.split("-", 1)[1] if "-" in event else event


# ---------------------------------------------------------------- S3 helpers
def _list(s3, bucket, prefix):
    keys, tok = [], None
    while True:
        r = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, **({"ContinuationToken": tok} if tok else {}))
        keys += [o["Key"] for o in r.get("Contents", [])]
        tok = r.get("NextContinuationToken")
        if not tok:
            return keys


def _exists(s3, bucket, key) -> bool:
    r = s3.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
    return any(o["Key"] == key for o in r.get("Contents", []))


def _read_table(s3, bucket, key) -> pa.Table:
    import io
    return pq.read_table(io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))


# ---------------------------------------------------------------- typing
def _blank_to_null(arr: pa.ChunkedArray) -> pa.ChunkedArray:
    trimmed = pc.utf8_trim_whitespace(arr)
    return pc.if_else(pc.equal(trimmed, ""), pa.scalar(None, arr.type), arr)


def typed(table: pa.Table) -> pa.Table:
    """Strings -> float64 / int64 / UTC timestamps for known columns. Strict: raises
    pa.ArrowInvalid on any non-empty value that doesn't parse. Typed columns pass through.
    All-empty (null-typed) columns get their proper type; other text stays string."""
    cols, names = [], []
    for name in table.column_names:
        col = table[name]
        if pa.types.is_null(col.type):        # all values empty in this file: give it its real type
            target = (pa.float64() if name in FLOAT_COLS else pa.int64() if name in INT_COLS
                      else TS_TYPE if name in TIME_COLS else pa.string())
            cols.append(pa.nulls(len(col), target))
            names.append(name)
            continue
        if pa.types.is_large_string(col.type):
            col = col.cast(pa.string())
        if name in FLOAT_COLS | INT_COLS | TIME_COLS and (pa.types.is_string(col.type) or pa.types.is_large_string(col.type)):
            col = _blank_to_null(col)
            target = pa.float64() if name in FLOAT_COLS else pa.int64() if name in INT_COLS else TS_TYPE
            try:
                col = pc.cast(col, target)
            except pa.ArrowInvalid as e:
                raise pa.ArrowInvalid(f"column {name!r}: {e}") from None
        elif name in TIME_COLS and pa.types.is_timestamp(col.type):
            col = pc.cast(col, TS_TYPE, safe=False)     # ns -> us: truncate sub-µs digits
        elif name in FLOAT_COLS and not pa.types.is_floating(col.type) and not pa.types.is_null(col.type):
            col = pc.cast(col, pa.float64())
        cols.append(col)
        names.append(name)
    return pa.Table.from_arrays(cols, names=names)


def with_optional(table: pa.Table) -> pa.Table:
    """Add any missing OPTIONAL_COLS as typed nulls (files from before the recorder upgrade)."""
    for name, typ in OPTIONAL_COLS.items():
        if name not in table.column_names:
            table = table.append_column(pa.field(name, typ), pa.nulls(table.num_rows, typ))
    return table


def _conform(table: pa.Table, schema: pa.Schema) -> pa.Table:
    """Match a writer's schema: same column order, missing columns as nulls. New columns abort."""
    extra = set(table.column_names) - set(schema.names)
    if extra:
        raise ValueError(f"unexpected new columns {sorted(extra)} — refusing to drop data")
    cols = [table[f.name].cast(f.type) if f.name in table.column_names else pa.nulls(table.num_rows, f.type)
            for f in schema]
    return pa.Table.from_arrays(cols, schema=schema)


# ---------------------------------------------------------------- one group
class _GameFiles:
    """One local ParquetWriter per game (key), with bounded in-memory buffers."""

    def __init__(self, tmpdir):
        self.tmpdir = tmpdir
        self.writers, self.paths, self.rows = {}, {}, defaultdict(int)
        self.buf, self.buf_rows = defaultdict(list), defaultdict(int)

    def add(self, key, table):
        self.buf[key].append(table)
        self.buf_rows[key] += table.num_rows
        if self.buf_rows[key] >= ROW_GROUP_ROWS:
            self._flush(key)
        if sum(self.buf_rows.values()) > MAX_BUFFERED_ROWS:
            for e in list(self.buf):
                self._flush(e)

    def _flush(self, key):
        if not self.buf[key]:
            return
        if key not in self.writers:
            schema = self.buf[key][0].schema
            path = os.path.join(self.tmpdir, f"{len(self.paths)}.parquet")
            self.writers[key] = pq.ParquetWriter(path, schema, compression="zstd")
            self.paths[key] = path
        w = self.writers[key]
        t = pa.concat_tables([_conform(b, w.schema) for b in self.buf[key]])
        w.write_table(t)
        self.rows[key] += t.num_rows
        self.buf[key], self.buf_rows[key] = [], 0

    def close(self):
        for e in list(self.buf):
            self._flush(e)
        for w in self.writers.values():
            w.close()
        return dict(self.paths), dict(self.rows)


def compact_group(s3, bucket, sport, channel, date, sources, delete=False, dry_run=False) -> dict:
    stats = {"rows": 0, "files": 0, "games": 0, "skipped": 0, "deleted": 0, "status": ""}
    mkey = manifest_key(channel, sport, date)
    if _exists(s3, bucket, mkey):
        m = json.loads(s3.get_object(Bucket=bucket, Key=mkey)["Body"].read())
        done = set(m["sources"])
        leftover = [k for k in sources if k in done]
        unexpected = [k for k in sources if k not in done]
        if unexpected:
            log.warning("%s: %d source files not in manifest (left alone), e.g. %s", mkey, len(unexpected), unexpected[0])
        if delete and leftover and not dry_run:
            _delete(s3, bucket, leftover)
            stats["deleted"] = len(leftover)
        stats["status"] = "already compacted"
        return stats

    with tempfile.TemporaryDirectory() as tmp:
        files = _GameFiles(tmp)
        used = []
        event_rows = defaultdict(int)
        for key in sorted(sources):                      # epoch-ms file names -> chronological
            t = _read_table(s3, bucket, key)
            if "market_ticker" not in t.column_names:
                stats["skipped"] += 1
                continue
            t = with_optional(typed(t))                   # raises before anything is uploaded
            event = pc.replace_substring_regex(t["market_ticker"], r"-[^-]*$", "")
            game = pc.replace_substring_regex(event, r"^[^-]*-", "")
            t = t.drop_columns([c for c in ("event_ticker",) if c in t.column_names]).append_column("event_ticker", event)
            for vc in pc.value_counts(event).to_pylist():
                event_rows[vc["values"]] += vc["counts"]
            for g in pc.unique(game).to_pylist():
                files.add(g, t.filter(pc.equal(game, g)))
            stats["rows"] += t.num_rows
            used.append(key)
        paths, rows = files.close()
        if sum(rows.values()) != stats["rows"]:
            raise RuntimeError(f"row count mismatch: read {stats['rows']}, wrote {sum(rows.values())}")
        stats["files"], stats["games"] = len(used), len(paths)
        if dry_run or not used:
            stats["status"] = "dry run" if dry_run else "nothing to do"
            return stats
        for game, path in paths.items():
            if pq.read_metadata(path).num_rows != rows[game]:
                raise RuntimeError(f"{game}: local file row count mismatch")
            hkey = history_key(channel, sport, date, game)
            s3.upload_file(path, bucket, hkey)
            if s3.head_object(Bucket=bucket, Key=hkey)["ContentLength"] != os.path.getsize(path):
                raise RuntimeError(f"{hkey}: uploaded size mismatch")
    manifest = {"sport": sport, "channel": channel, "date": date, "created": datetime.now(timezone.utc).isoformat(),
                "rows": stats["rows"], "games": rows, "events": dict(event_rows), "sources": used}
    s3.put_object(Bucket=bucket, Key=mkey, Body=json.dumps(manifest).encode(), ContentType="application/json")
    if delete:
        _delete(s3, bucket, used)
        stats["deleted"] = len(used)
    stats["status"] = "compacted"
    return stats


def _delete(s3, bucket, keys):
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]], "Quiet": True})


# ---------------------------------------------------------------- all groups
def plan(s3, bucket, before: str) -> dict[tuple, list[str]]:
    """(sport, channel, date) -> live source keys, for sports days strictly before `before`."""
    groups = defaultdict(list)
    for key in _list(s3, bucket, LIVE):
        p = dict(_PART.findall(key))
        if {"sport", "channel", "date"} <= p.keys() and "game" not in p and p["date"] < before:
            groups[(p["sport"], p["channel"], p["date"])].append(key)
    return groups


def compact(s3, bucket, before: str | None = None, delete=False, dry_run=False) -> dict:
    before = before or sports_day()
    totals = defaultdict(int)
    failures = []
    for (sport, channel, date), sources in sorted(plan(s3, bucket, before).items()):
        t0 = time.time()
        try:
            st = compact_group(s3, bucket, sport, channel, date, sources, delete=delete, dry_run=dry_run)
        except Exception as e:  # noqa: BLE001 - one bad group must not block the others
            log.error("%s/%s/%s FAILED: %s", sport, channel, date, e)
            failures.append(f"{sport}/{channel}/{date}: {e}")
            continue
        log.info("%s/%s/%s: %s — %d rows from %d files into %d games, %d deleted (%.0fs)",
                 sport, channel, date, st["status"], st["rows"], st["files"], st["games"], st["deleted"], time.time() - t0)
        for k in ("rows", "files", "games", "deleted", "skipped"):
            totals[k] += st[k]
    totals["failed_groups"] = len(failures)
    return {**totals, "failures": failures}
