"""
Pipeline Scheduler
==================
Runs the ETL pipeline on a configurable schedule using Python's schedule library.
Can also be triggered manually or via cron.

Usage:
    python scheduler.py               # Run on schedule (every 6 hours)
    python scheduler.py --run-once    # Run immediately once and exit
"""

import schedule
import time
import logging
import argparse
from etl_pipeline import run_pipeline

log = logging.getLogger(__name__)

def job():
    log.info("Scheduled pipeline run triggered.")
    try:
        run_pipeline()
    except Exception as e:
        log.error(f"Pipeline run failed: {e}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-once", action="store_true", help="Run once and exit")
    args = parser.parse_args()

    if args.run_once:
        job()
    else:
        print("Scheduler started. Pipeline runs every 6 hours. Press Ctrl+C to stop.")
        schedule.every(6).hours.do(job)
        schedule.run_all()  # Run immediately on start
        while True:
            schedule.run_pending()
            time.sleep(60)
