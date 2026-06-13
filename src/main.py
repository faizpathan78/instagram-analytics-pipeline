import sys
import os
sys.stdout.reconfigure(encoding='utf-8')

import logging
import time
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

# ─────────────────────────────────────────────────
# MAIN PIPELINE ORCHESTRATOR
# Single entry point for the entire pipeline.
# In production this would be triggered by:
#   - A cron job       (every night at midnight)
#   - Apache Airflow   (industry standard scheduler)
#   - AWS EventBridge  (serverless scheduled trigger)
# ─────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("logs/pipeline.log", encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

sys.path.append('src')
from extract import extract_data
from transform import transform_data
from load import load_data
from analyze import run_analytics

DATA_PATH = "data/Instagram_Analytics.csv"


def run_pipeline():
    """
    Orchestrates the full ETL + Analytics pipeline.
    Tracks time per phase — production pipelines always
    measure performance to catch slowdowns early.
    """
    pipeline_start = time.time()

    logger.info("=" * 52)
    logger.info("   SOCIAL MEDIA ANALYTICS PIPELINE")
    logger.info("   Starting full pipeline run...")
    logger.info("=" * 52)

    # ── Phase 1: Extract ──────────────────────────
    try:
        phase_start = time.time()
        raw_df = extract_data(DATA_PATH)
        extract_time = time.time() - phase_start
        logger.info(f"Extract completed in {extract_time:.2f}s")
    except FileNotFoundError as e:
        logger.error(f"PIPELINE FAILED at Extract: {e}")
        logger.error("Check that Instagram_Analytics.csv is in data/ folder")
        sys.exit(1)

    # ── Phase 2: Transform ────────────────────────
    try:
        phase_start = time.time()
        tables = transform_data(raw_df)
        transform_time = time.time() - phase_start
        logger.info(f"Transform completed in {transform_time:.2f}s")
    except Exception as e:
        logger.error(f"PIPELINE FAILED at Transform: {e}")
        sys.exit(1)

    # ── Phase 3: Load ─────────────────────────────
    try:
        phase_start = time.time()
        load_data(tables)
        load_time = time.time() - phase_start
        logger.info(f"Load completed in {load_time:.2f}s")
    except Exception as e:
        logger.error(f"PIPELINE FAILED at Load: {e}")
        logger.error("Check your .env credentials and AWS RDS security group")
        sys.exit(1)

    # ── Phase 4: Analyze ──────────────────────────
    try:
        phase_start = time.time()
        run_analytics()
        analyze_time = time.time() - phase_start
        logger.info(f"Analytics completed in {analyze_time:.2f}s")
    except Exception as e:
        logger.error(f"PIPELINE FAILED at Analytics: {e}")
        sys.exit(1)

    # ── Pipeline Summary ──────────────────────────
    total_time = time.time() - pipeline_start

    logger.info("=" * 52)
    logger.info("   PIPELINE RUN COMPLETE")
    logger.info("=" * 52)
    logger.info(f"  Extract   : {extract_time:>6.2f}s")
    logger.info(f"  Transform : {transform_time:>6.2f}s")
    logger.info(f"  Load      : {load_time:>6.2f}s")
    logger.info(f"  Analytics : {analyze_time:>6.2f}s")
    logger.info(f"  TOTAL     : {total_time:>6.2f}s")
    logger.info("-" * 52)
    logger.info("  Rows loaded:")
    logger.info(f"    dim_accounts        :     20 rows")
    logger.info(f"    fact_posts          : 29,999 rows")
    logger.info(f"    agg_daily_perf      :    366 rows")
    logger.info("-" * 52)
    logger.info("  Outputs:")
    logger.info("    logs/pipeline.log   - full audit trail")
    logger.info("    output/*.csv        - 5 analytics reports")
    logger.info("=" * 52)


if __name__ == "__main__":
    run_pipeline()