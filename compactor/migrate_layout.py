"""One-off (2026-12-06): move history from the old per-event layout to the per-game layout.

  old      kalshi/history/sport=S/event=E/channel=C/date=D/part-0.parquet
           kalshi/history/_manifests/sport=S/channel=C/date=D.json
  interim  kalshi/history/channel=C/sport=S/date=D/game=G/part-0.parquet     (used for a few hours)
           kalshi/history/_manifests/channel=C/sport=S/date=D.json
  new      kalshi/history/sport=S/channel=C/date=D/game=G/part-0.parquet
           kalshi/history/_manifests/sport=S/channel=C/date=D.json

Each game's event files (one per series) are merged into one file per channel/game/day, sorted
chronologically (trades by Kalshi time), and row counts are checked. Old manifests/markers are
rewritten at the new paths. Old objects are deleted only after every new file is written and
verified (S3 versioning keeps them recoverable for 30 days).

    python -m compactor.migrate_layout            # dry run: print the plan
    python -m compactor.migrate_layout --apply    # old per-event layout -> new
    python -m compactor.migrate_layout --interim --apply   # interim channel-first layout -> new (plain copies)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import tempfile
from collections import defaultdict

import boto3
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from compactor.compact import HISTORY, _delete, _list, _read_table, game_of, history_key, manifest_key
from compactor.trades import recovery_key

log = logging.getLogger("compactor.migrate")
OLD_FILE = re.compile(rf"^{HISTORY}/sport=([^/]+)/event=([^/]+)/channel=([^/]+)/date=([^/]+)/part-0\.parquet$")
OLD_MANIFEST = re.compile(rf"^{HISTORY}/_manifests/sport=([^/]+)/channel=([^/]+)/date=([^/]+)\.json$")


def _merge(tables: list[pa.Table], channel: str) -> pa.Table:
    t = pa.concat_tables(tables, promote_options="permissive")
    keys = [("kalshi_ts", "ascending"), ("ts", "ascending")] if channel == "trade" else [("ts", "ascending")]
    keys = [k for k in keys if k[0] in t.column_names]
    return t.take(pc.sort_indices(t, sort_keys=keys, null_placement="at_end")) if keys else t


def migrate(s3, bucket, apply=False) -> dict:
    keys = _list(s3, bucket, f"{HISTORY}/")
    groups: dict[tuple, list[tuple[str, str]]] = defaultdict(list)
    for k in keys:
        m = OLD_FILE.match(k)
        if m:
            sport, event, channel, date = m.groups()
            groups[(channel, sport, date, game_of(event))].append((event, k))
    manifests = [(k, OLD_MANIFEST.match(k).groups()) for k in keys if OLD_MANIFEST.match(k)]
    log.info("old layout: %d files -> %d game files; %d manifests/markers",
             sum(len(v) for v in groups.values()), len(groups), len(manifests))
    if not apply:
        for (channel, sport, date, game), evs in sorted(groups.items())[:8]:
            log.info("  %s  <-  %s", history_key(channel, sport, date, game), ", ".join(e for e, _ in evs))
        return {"files": len(groups), "applied": False}

    old_done = []
    with tempfile.TemporaryDirectory() as tmp:
        for (channel, sport, date, game), evs in sorted(groups.items()):
            tables = [_read_table(s3, bucket, k) for _, k in evs]
            want = sum(t.num_rows for t in tables)
            out = _merge(tables, channel)
            path = os.path.join(tmp, "part-0.parquet")
            pq.write_table(out, path, compression="zstd")
            if pq.read_metadata(path).num_rows != want:
                raise RuntimeError(f"{channel}/{game}/{date}: row count mismatch")
            nk = history_key(channel, sport, date, game)
            s3.upload_file(path, bucket, nk)
            if s3.head_object(Bucket=bucket, Key=nk)["ContentLength"] != os.path.getsize(path):
                raise RuntimeError(f"{nk}: uploaded size mismatch")
            old_done += [k for _, k in evs]
    for k, (sport, channel, date) in manifests:
        m = json.loads(s3.get_object(Bucket=bucket, Key=k)["Body"].read())
        if channel == "trade_recovery":
            nk = recovery_key(sport, date)
            m["games"] = m.pop("events", {})            # was keyed by event; same counts, kept for the record
        else:
            nk = manifest_key(channel, sport, date)
            games = defaultdict(int)
            for ev, n in m.get("events", {}).items():
                games[game_of(ev)] += n
            m["games"] = dict(games)
        m["migrated_from"] = k
        s3.put_object(Bucket=bucket, Key=nk, Body=json.dumps(m).encode(), ContentType="application/json")
        old_done.append(k)
    _delete(s3, bucket, old_done)
    log.info("migrated %d game files and %d manifests; deleted %d old objects", len(groups), len(manifests), len(old_done))
    return {"files": len(groups), "manifests": len(manifests), "deleted": len(old_done), "applied": True}


INTERIM_FILE = re.compile(rf"^{HISTORY}/channel=([^/]+)/sport=([^/]+)/date=([^/]+)/game=([^/]+)/part-0\.parquet$")
INTERIM_MANIFEST = re.compile(rf"^{HISTORY}/_manifests/channel=([^/]+)/sport=([^/]+)/date=([^/]+)\.json$")


def from_interim(s3, bucket, apply=False) -> dict:
    """channel-first interim layout -> sport-first: same files, new keys (server-side copies)."""
    moves = []
    for k in _list(s3, bucket, f"{HISTORY}/"):
        m = INTERIM_FILE.match(k)
        if m:
            channel, sport, date, game = m.groups()
            moves.append((k, history_key(channel, sport, date, game)))
            continue
        m = INTERIM_MANIFEST.match(k)
        if m:
            channel, sport, date = m.groups()
            moves.append((k, recovery_key(sport, date) if channel == "trade_recovery" else manifest_key(channel, sport, date)))
    log.info("interim layout: %d objects to move, e.g. %s -> %s", len(moves), *(moves[0] if moves else ("-", "-")))
    if not apply:
        return {"moves": len(moves), "applied": False}
    for src, dst in moves:
        s3.copy_object(Bucket=bucket, Key=dst, CopySource={"Bucket": bucket, "Key": src})
        if s3.head_object(Bucket=bucket, Key=dst)["ContentLength"] != s3.head_object(Bucket=bucket, Key=src)["ContentLength"]:
            raise RuntimeError(f"{dst}: size mismatch after copy")
    _delete(s3, bucket, [src for src, _ in moves])
    log.info("moved %d objects", len(moves))
    return {"moves": len(moves), "applied": True}


def main():
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--interim", action="store_true", help="move the interim channel-first layout")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s — %(message)s")
    s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-1"))
    fn = from_interim if a.interim else migrate
    print(fn(s3, os.environ["AWS_S3_BUCKET"], apply=a.apply))


if __name__ == "__main__":
    main()
