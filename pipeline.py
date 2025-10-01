"""
pipeline.py
Main ETL pipeline orchestrator for OMICS variant data.

Usage:
    python pipeline.py                          # runs with default simulated data
    python pipeline.py --input path/to/file.csv
    python pipeline.py --input data/raw_variants.csv --db output/variants.db
    python pipeline.py --use-postgres           # requires PostgreSQL setup

Author: Vedika Jeswani Judyani
GitHub: github.com/vjudyani
"""

import os
import sys
import logging
import argparse
from datetime import datetime

# Setup logging
os.makedirs('../output/logs', exist_ok=True)
log_file = f"../output/logs/etl_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# Add scripts dir to path
sys.path.insert(0, os.path.dirname(__file__))

from generate_data import generate_dataset
from extract import extract, profile_raw_data
from transform import transform
from load import load_sqlite, load_postgresql
from report import generate_report


def run_pipeline(input_file: str = None,
                 db_path: str = '../output/variants.db',
                 use_postgres: bool = False,
                 pg_config: dict = None) -> dict:
    """
    Run the full OMICS ETL pipeline:
        Extract → Transform → Load → Report

    Args:
        input_file  : Path to raw CSV/TSV variant file. If None, generates simulated data.
        db_path     : SQLite database output path.
        use_postgres: If True, load into PostgreSQL instead of SQLite.
        pg_config   : PostgreSQL connection config dict.

    Returns:
        Summary dictionary with pipeline results.
    """

    logger.info("=" * 60)
    logger.info("OMICS ETL PIPELINE — START")
    logger.info(f"Run timestamp: {datetime.now().isoformat()}")
    logger.info("=" * 60)

    # ── GENERATE DATA (if no input provided) ────────────────────────────────
    if input_file is None:
        logger.info("[PIPELINE] No input file specified — generating simulated data")
        os.makedirs('../data', exist_ok=True)
        input_file = '../data/raw_variants.csv'
        if not os.path.exists(input_file):
            df_sim = generate_dataset(300)
            df_sim.to_csv(input_file, index=False)
            logger.info(f"[PIPELINE] Simulated data saved: {input_file}")

    # ── EXTRACT ─────────────────────────────────────────────────────────────
    logger.info("\n--- PHASE 1: EXTRACT ---")
    raw_df = extract(input_file)
    raw_df.attrs['source_file'] = input_file
    raw_profile = profile_raw_data(raw_df)

    # ── TRANSFORM ────────────────────────────────────────────────────────────
    logger.info("\n--- PHASE 2: TRANSFORM ---")
    clean_df, flagged_df, transform_report = transform(raw_df)
    transform_report['source_file'] = input_file

    # Save intermediate files
    os.makedirs('../output/cleaned', exist_ok=True)
    clean_df.to_csv('../output/cleaned/clean_variants.csv', index=False)
    flagged_df.to_csv('../output/cleaned/flagged_variants.csv', index=False)
    logger.info(f"[PIPELINE] Clean records saved: output/cleaned/clean_variants.csv")
    logger.info(f"[PIPELINE] Flagged records saved: output/cleaned/flagged_variants.csv")

    # ── LOAD ─────────────────────────────────────────────────────────────────
    logger.info("\n--- PHASE 3: LOAD ---")
    if use_postgres and pg_config:
        load_result = load_postgresql(clean_df, flagged_df, transform_report, **pg_config)
    else:
        load_result = load_sqlite(clean_df, flagged_df, transform_report, db_path=db_path)

    # ── REPORT ────────────────────────────────────────────────────────────────
    logger.info("\n--- PHASE 4: REPORT ---")
    generate_report(raw_profile, transform_report, load_result, clean_df, flagged_df)

    # ── SUMMARY ──────────────────────────────────────────────────────────────
    logger.info("\n" + "=" * 60)
    logger.info("PIPELINE COMPLETE — SUMMARY")
    logger.info(f"  Input records    : {transform_report['input_records']}")
    logger.info(f"  Duplicates removed: {transform_report['duplicates_removed']}")
    logger.info(f"  Clean records    : {transform_report['clean_records']}")
    logger.info(f"  Flagged records  : {transform_report['flagged_records']}")
    logger.info(f"  HGVS valid       : {transform_report['hgvs_valid']}")
    logger.info(f"  Log file         : {log_file}")
    logger.info("=" * 60)

    return {
        'raw_profile': raw_profile,
        'transform_report': transform_report,
        'load_result': load_result,
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='OMICS ETL Pipeline')
    parser.add_argument('--input', type=str, default=None,
                        help='Path to input CSV/TSV file (default: generates simulated data)')
    parser.add_argument('--db', type=str, default='../output/variants.db',
                        help='SQLite database path')
    parser.add_argument('--use-postgres', action='store_true',
                        help='Load into PostgreSQL instead of SQLite')
    args = parser.parse_args()

    pg_config = None
    if args.use_postgres:
        pg_config = {
            'host': 'localhost',
            'port': 5432,
            'database': 'genomics_db',
            'user': 'postgres',
            'password': ''
        }

    run_pipeline(
        input_file=args.input,
        db_path=args.db,
        use_postgres=args.use_postgres,
        pg_config=pg_config
    )
