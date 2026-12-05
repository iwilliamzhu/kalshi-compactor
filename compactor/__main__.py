"""Run one compaction pass and exit (Railway cron runs this once a day).

    python -m compactor                       # compact all finished sports days
    python -m compactor --dry-run             # read + type + split, upload nothing
    python -m compactor --before 2026-12-05   # only days strictly before this date

Environment: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_S3_BUCKET, AWS_REGION (default us-east-1),
COMPACT_DELETE_SOURCES=true to delete live files once their group is compacted (default false).
"""
import argparse
import logging
import os
import sys

import boto3

from compactor.compact import compact


def main():
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--before", help="compact sports days strictly before this date (default: current sports day)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s — %(message)s")
    bucket = os.environ["AWS_S3_BUCKET"]
    s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-1"))
    delete = os.environ.get("COMPACT_DELETE_SOURCES", "false").lower() == "true"
    result = compact(s3, bucket, before=a.before, delete=delete, dry_run=a.dry_run)
    logging.getLogger("compactor").info("done: %s", result)
    sys.exit(1 if result["failed_groups"] else 0)


if __name__ == "__main__":
    main()
