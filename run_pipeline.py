"""
run_pipeline.py — Main ETL Pipeline Entry Point
Usage:
    python run_pipeline.py                  # local CSV → PostgreSQL + S3
    python run_pipeline.py --source s3      # S3 raw → clean → PostgreSQL + S3
    python run_pipeline.py --skip-s3        # skip S3 integration
    python run_pipeline.py --generate       # regenerate raw dataset first
"""

import argparse
import logging
import os
import sys
import time
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# ── Path setup ───────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
LOG_DIR = BASE_DIR / "logs"
SQL_DIR = BASE_DIR / "sql"
LOG_DIR.mkdir(exist_ok=True)

# ── Logging setup ─────────────────────────────────────────────────────────────
log_filename = LOG_DIR / f"pipeline_{time.strftime('%Y%m%d_%H%M%S')}.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    handlers=[
        logging.FileHandler(log_filename),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("pipeline")

# ── Import ETL modules ────────────────────────────────────────────────────────
sys.path.insert(0, str(BASE_DIR))
from etl.extractor import Extractor
from etl.transformer import Transformer
from etl.loader import Loader


def build_config(args) -> dict:
    return {
        "source": args.source,
        "raw_filepath": str(DATA_DIR / "raw_hotel_bookings.csv"),
        "rejected_log": str(LOG_DIR / "rejected_records.csv"),
        "s3_bucket": os.getenv("S3_BUCKET", ""),
        "s3_raw_key": os.getenv("S3_RAW_KEY", "raw/hotel_bookings_raw.csv"),
        "s3_clean_key": os.getenv("S3_CLEAN_KEY", "processed/hotel_bookings_clean.csv"),
        "db": {
            "host": os.getenv("POSTGRES_HOST", "localhost"),
            "port": int(os.getenv("POSTGRES_PORT", 5432)),
            "dbname": os.getenv("POSTGRES_DB", "hotel_etl"),
            "user": os.getenv("POSTGRES_USER", "postgres"),
            "password": os.getenv("POSTGRES_PASSWORD", ""),
        },
        "skip_s3": args.skip_s3,
    }


def run_pipeline(args):
    start_time = time.time()
    logger.info("=" * 60)
    logger.info("  HOTEL BOOKINGS ETL PIPELINE STARTING")
    logger.info("=" * 60)

    config = build_config(args)

    # ── Step 0: Generate dataset if requested ─────────────────────────────────
    if args.generate:
        logger.info("STEP 0: Generating raw dataset...")
        import subprocess
        result = subprocess.run(
            [sys.executable, str(DATA_DIR / "generate_dataset.py")],
            capture_output=True, text=True
        )
        logger.info(result.stdout)
        if result.returncode != 0:
            logger.error(result.stderr)
            sys.exit(1)

    # ── Step 1: Extract ───────────────────────────────────────────────────────
    logger.info("STEP 1: EXTRACT — Loading raw data")
    extractor = Extractor(config)
    df_raw = extractor.extract(filepath=config["raw_filepath"])
    logger.info(f"  Rows extracted: {len(df_raw)}")

    # ── Step 1b: Upload raw to S3 ─────────────────────────────────────────────
    s3_config = {
        "bucket": config["s3_bucket"],
        "raw_key": config["s3_raw_key"],
        "clean_key": config["s3_clean_key"],
    }
    loader = Loader(db_config=config["db"], s3_config=s3_config)

    if not config["skip_s3"] and config["s3_bucket"]:
        logger.info("STEP 1b: Uploading raw file to S3...")
        try:
            raw_s3_uri = loader.upload_raw_to_s3(config["raw_filepath"])
            logger.info(f"  Raw data stored at: {raw_s3_uri}")
        except Exception as e:
            logger.warning(f"  S3 upload skipped (non-fatal): {e}")
    else:
        logger.info("STEP 1b: Skipping S3 raw upload (no bucket configured or --skip-s3)")

    # ── Step 2: Transform ─────────────────────────────────────────────────────
    logger.info("STEP 2: TRANSFORM — Cleaning and standardizing data")
    transformer = Transformer(rejected_log_path=config["rejected_log"])
    df_clean = transformer.transform(df_raw)
    logger.info(f"  Clean records: {len(df_clean)}")
    logger.info(f"  Rejected records: {len(df_raw) - len(df_clean)}")

    # Save clean CSV locally
    clean_csv_path = DATA_DIR / "cleaned_hotel_bookings.csv"
    df_clean.to_csv(clean_csv_path, index=False)
    logger.info(f"  Clean data saved locally: {clean_csv_path}")

    # ── Step 2b: Upload clean to S3 ───────────────────────────────────────────
    if not config["skip_s3"] and config["s3_bucket"]:
        logger.info("STEP 2b: Uploading clean data to S3...")
        try:
            clean_s3_uri = loader.upload_clean_to_s3(df_clean)
            logger.info(f"  Clean data stored at: {clean_s3_uri}")
        except Exception as e:
            logger.warning(f"  S3 clean upload skipped (non-fatal): {e}")
    else:
        logger.info("STEP 2b: Skipping S3 clean upload")

    # ── Step 3: Load schema ───────────────────────────────────────────────────
    logger.info("STEP 3: LOAD — Applying database schema")
    try:
        loader.run_schema(str(SQL_DIR / "schema.sql"))
    except Exception as e:
        logger.error(f"Schema error: {e}")
        logger.error("Make sure PostgreSQL is running and credentials are correct in .env")
        sys.exit(1)

    # ── Step 4: Load data ─────────────────────────────────────────────────────
    logger.info("STEP 4: LOAD — Inserting clean records into PostgreSQL")
    try:
        inserted = loader.load_to_postgres(df_clean, table="hotel_bookings")
        logger.info(f"  Records loaded into PostgreSQL: {inserted}")
    except Exception as e:
        logger.error(f"Load failed: {e}")
        sys.exit(1)

    # ── Done ──────────────────────────────────────────────────────────────────
    elapsed = round(time.time() - start_time, 2)
    logger.info("=" * 60)
    logger.info(f"  PIPELINE COMPLETE in {elapsed}s")
    logger.info(f"  Raw records      : {len(df_raw)}")
    logger.info(f"  Clean records    : {len(df_clean)}")
    logger.info(f"  Rejected records : {len(df_raw) - len(df_clean)}")
    logger.info(f"  Log file         : {log_filename}")
    logger.info("=" * 60)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Hotel Bookings ETL Pipeline")
    parser.add_argument(
        "--source", choices=["local", "s3"], default="local",
        help="Data source: local CSV or S3"
    )
    parser.add_argument(
        "--skip-s3", action="store_true",
        help="Skip all S3 integration steps"
    )
    parser.add_argument(
        "--generate", action="store_true",
        help="Regenerate the raw dataset before running the pipeline"
    )
    args = parser.parse_args()
    run_pipeline(args)
