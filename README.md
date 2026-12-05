# kalshi-compactor

Daily job that turns [kalshi-recorder](https://github.com/iwilliamzhu/kalshi-recorder)'s live
files into per-game history files. Runs as its own Railway service on a cron schedule, so a
heavy night never touches the recorder's memory.

```
kalshi/live/sport=S/channel=C/date=D/{epoch_ms}.parquet          written by the recorder every flush
kalshi/history/sport=S/event=E/channel=C/date=D/part-0.parquet   written here, one per game/channel/day
kalshi/history/_manifests/sport=S/channel=C/date=D.json          which live files went into a group
```

`date` is the US sports day in Central time (rolls over at 5am CT).

## How it works
Streams one live file at a time (pyarrow), types columns (prices/sizes float64, `clock` int64,
timestamps UTC), splits rows by game and appends them to one local Parquet file per game.
Memory stays at a few hundred MB however big the night was. Each game's file is uploaded and
checked; the group's row counts must add up exactly; then a manifest is written. Groups with a
manifest are never rebuilt, so re-runs can't duplicate data.

## Run
```
python -m compactor              # compact all finished sports days
python -m compactor --dry-run    # read/type/split only, upload nothing
```
Env: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_S3_BUCKET`, `AWS_REGION`,
`COMPACT_DELETE_SOURCES=true` to delete live files after their group is compacted (default off).

## Deploy (Railway)
New service from this repo. `railway.toml` sets the cron schedule (12:00 UTC daily) and
no restarts. Copy the AWS variables from the recorder service.
