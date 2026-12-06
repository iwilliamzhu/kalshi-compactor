# kalshi-compactor

Daily job that turns [kalshi-recorder](https://github.com/iwilliamzhu/kalshi-recorder)'s live
files into per-game history files. Runs as its own Railway service on a cron schedule, so a
heavy night never touches the recorder's memory.

```
kalshi/live/sport=S/channel=C/date=D/{epoch_ms}.parquet                 written by the recorder every flush
kalshi/history/sport=S/channel=C/date=D/game=G/part-0.parquet           written here, one per channel/game/day
kalshi/history/_manifests/sport=S/channel=C/date=D.json                 which live files went into a group
```

`game` is the event ticker without its series (e.g. `26DEC05BOSDET`): one file holds every
series of that game (game winner, spread, total, team totals; `event_ticker` / `market_ticker`
say which). Sport, then channel, so cross-game studies (one channel over many games and days)
list only what they need; DuckDB/pyarrow can filter on any of the `key=value` folders. (Before
2026-12-06 history was per event: `sport=S/event=E/channel=C/date=D/`; `compactor/migrate_layout.py`
moved it.)

`date` is the US sports day in Central time (rolls over at 5am CT).

## How it works
Streams one live file at a time (pyarrow), types columns (prices/sizes float64, `clock` int64,
timestamps UTC), splits rows by game and appends them to one local Parquet file per game.
Memory stays at a few hundred MB however big the night was. Each game's file is uploaded and
checked; the group's row counts must add up exactly; then a manifest is written. Groups with a
manifest are never rebuilt, so re-runs can't duplicate data.

## Trade recovery
After compaction, each compacted day (without a recovery marker) gets its trade history
completed from Kalshi's public REST trade history (`compactor/trades.py`): every recorded trade
gets Kalshi's own timestamp (`kalshi_ts`, matched by `trade_id`), trades the recorder never
received are added with `source="rest"` (and `ts` null), and the file is re-sorted by Kalshi time.
Marker: `kalshi/history/_manifests/sport=S/channel=trade_recovery/date=D.json`. No Kalshi keys
needed. Dec 4 dry run: ~6.5 min, 1,764 REST calls; recovered 3.5–5.4% missing trades per sport
(more for NFL, whose markets traded before the recorder started that day).

## Schema changes
Columns the recorder added on 2026-12-05 (`kalshi_ts` on every channel, `sid`/`seq`) are filled
with nulls for older files, so a day spanning the upgrade compacts. Any other new column still
aborts the group (nothing is silently dropped). `kalshi/recorder/` (sequence-gap log) is not compacted.

## Run
```
python -m compactor              # compact all finished sports days
python -m compactor --dry-run    # read/type/split only, upload nothing
python -m compactor --no-trade-recovery
```
Env: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_S3_BUCKET`, `AWS_REGION`,
`COMPACT_DELETE_SOURCES=true` to delete live files after their group is compacted (default off).

## Deploy (Railway)
New service from this repo. Set in the Railway dashboard (Settings → Deploy) — Railway no longer
applies `railway.toml` to new services, so the file is documentation only:
cron schedule `0 12 * * *` (12:00 UTC = 6am CST / 7am CDT) and restart policy Never.
Copy the AWS variables from the recorder service; `COMPACT_DELETE_SOURCES=true`.
