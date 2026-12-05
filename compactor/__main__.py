"""Run one compaction pass and exit (Railway cron runs this once a day).

    python -m compactor                       # compact all finished sports days
    python -m compactor --dry-run             # read + type + split, upload nothing
    python -m compactor --before 2026-12-05   # only days strictly before this date
    python -m compactor --no-trade-recovery   # skip filling trades from Kalshi's REST history

After compaction, every compacted day without a recovery marker gets its trade history
completed and Kalshi-timestamped from Kalshi's public REST trade history (compactor/trades.py).

Environment: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_S3_BUCKET, AWS_REGION (default us-east-1),
COMPACT_DELETE_SOURCES=true to delete live files once their group is compacted (default false).
"""
import argparse
import logging
import os
import sys

import boto3

from compactor.compact import compact, sports_day
from compactor.trades import recover_all


def main():
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--before", help="compact sports days strictly before this date (default: current sports day)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--no-trade-recovery", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s — %(message)s")
    bucket = os.environ["AWS_S3_BUCKET"]
    s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-1"))
    delete = os.environ.get("COMPACT_DELETE_SOURCES", "false").lower() == "true"
    before = a.before or sports_day()
    result = compact(s3, bucket, before=before, delete=delete, dry_run=a.dry_run)
    logging.getLogger("compactor").info("compaction done: %s", result)
    failed = result["failed_groups"]
    if not a.no_trade_recovery:
        rec = recover_all(s3, bucket, before=before, dry_run=a.dry_run)
        logging.getLogger("compactor").info("trade recovery done: %s", rec)
        failed += len(rec["failures"])
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
