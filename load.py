"""
load.py
Load phase of the ETL pipeline.
Supports loading cleaned variant data into:
  - SQLite (default, no setup required — great for development/testing)
  - PostgreSQL (production-ready, requires psycopg2 and a running Postgres server)

Schema is designed to mirror a real clinical genomics database structure.
"""

import sqlite3
import pandas as pd
import logging
import os
from datetime import datetime

logger = logging.getLogger(__name__)

# ── SQLite Loader (default) ──────────────────────────────────────────────────

CREATE_VARIANTS_TABLE = """
CREATE TABLE IF NOT EXISTS variants (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    variant_id                  TEXT UNIQUE NOT NULL,
    gene_symbol                 TEXT NOT NULL,
    chromosome                  TEXT NOT NULL,
    position                    INTEGER NOT NULL,
    hgvs_notation               TEXT,
    variant_type                TEXT,
    clinical_significance       TEXT,
    consequence                 TEXT,
    gnomad_af                   REAL,
    clinvar_id                  TEXT,
    review_status               TEXT,
    submitter                   TEXT,
    submission_date             TEXT,
    quality_flags               TEXT,
    hgvs_valid                  INTEGER,
    transform_timestamp         TEXT,
    pipeline_version            TEXT,
    load_timestamp              TEXT
);
"""

CREATE_FLAGGED_TABLE = """
CREATE TABLE IF NOT EXISTS flagged_variants (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    variant_id                  TEXT,
    gene_symbol                 TEXT,
    chromosome                  TEXT,
    position                    REAL,
    hgvs_notation               TEXT,
    variant_type                TEXT,
    clinical_significance       TEXT,
    quality_flags               TEXT,
    flag_missing_gene           INTEGER,
    flag_missing_position       INTEGER,
    flag_missing_classification INTEGER,
    flag_invalid_chromosome     TEXT,
    flagged_at                  TEXT
);
"""

CREATE_ETL_LOG_TABLE = """
CREATE TABLE IF NOT EXISTS etl_run_log (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    run_timestamp       TEXT,
    source_file         TEXT,
    input_records       INTEGER,
    clean_records       INTEGER,
    flagged_records     INTEGER,
    duplicates_removed  INTEGER,
    pipeline_version    TEXT
);
"""

LOAD_COLUMNS = [
    'variant_id', 'gene_symbol', 'chromosome', 'position',
    'hgvs_notation', 'variant_type', 'clinical_significance',
    'consequence', 'gnomad_af', 'clinvar_id', 'review_status',
    'submitter', 'submission_date', 'quality_flags', 'hgvs_valid',
    'transform_timestamp', 'pipeline_version'
]

FLAGGED_COLUMNS = [
    'variant_id', 'gene_symbol', 'chromosome', 'position',
    'hgvs_notation', 'variant_type', 'clinical_significance',
    'quality_flags', 'flag_missing_gene', 'flag_missing_position',
    'flag_missing_classification', 'flag_invalid_chromosome'
]


def load_sqlite(clean_df: pd.DataFrame,
                flagged_df: pd.DataFrame,
                report: dict,
                db_path: str = '../output/variants.db') -> dict:
    """
    Load cleaned and flagged variants into a SQLite database.
    Creates tables if they don't exist.
    Uses INSERT OR IGNORE to prevent duplicate loads.
    """
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    logger.info(f"[LOAD] Connecting to SQLite database: {db_path}")

    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    # Create tables
    cursor.execute(CREATE_VARIANTS_TABLE)
    cursor.execute(CREATE_FLAGGED_TABLE)
    cursor.execute(CREATE_ETL_LOG_TABLE)
    conn.commit()

    # Load clean variants
    load_df = clean_df[[c for c in LOAD_COLUMNS if c in clean_df.columns]].copy()
    load_df['load_timestamp'] = datetime.now().isoformat()
    load_df['hgvs_valid'] = load_df['hgvs_valid'].astype(int) if 'hgvs_valid' in load_df else 0

    inserted = 0
    skipped = 0
    for _, row in load_df.iterrows():
        try:
            cursor.execute(
                f"INSERT OR IGNORE INTO variants ({', '.join(load_df.columns)}) "
                f"VALUES ({', '.join(['?' for _ in load_df.columns])})",
                tuple(row)
            )
            if cursor.rowcount > 0:
                inserted += 1
            else:
                skipped += 1
        except Exception as e:
            logger.warning(f"[LOAD] Failed to insert {row.get('variant_id', '?')}: {e}")

    conn.commit()
    logger.info(f"[LOAD] Variants → inserted: {inserted}, skipped (duplicate): {skipped}")

    # Load flagged variants
    flag_df = flagged_df[[c for c in FLAGGED_COLUMNS if c in flagged_df.columns]].copy()
    flag_df['flagged_at'] = datetime.now().isoformat()

    flag_inserted = 0
    for _, row in flag_df.iterrows():
        try:
            cursor.execute(
                f"INSERT INTO flagged_variants ({', '.join(flag_df.columns)}) "
                f"VALUES ({', '.join(['?' for _ in flag_df.columns])})",
                tuple(row)
            )
            flag_inserted += 1
        except Exception as e:
            logger.warning(f"[LOAD] Failed to insert flagged record: {e}")

    conn.commit()

    # Log ETL run
    cursor.execute("""
        INSERT INTO etl_run_log
        (run_timestamp, source_file, input_records, clean_records,
         flagged_records, duplicates_removed, pipeline_version)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, (
        datetime.now().isoformat(),
        report.get('source_file', 'unknown'),
        report.get('input_records', 0),
        report.get('clean_records', 0),
        report.get('flagged_records', 0),
        report.get('duplicates_removed', 0),
        '1.0.0'
    ))
    conn.commit()
    conn.close()

    load_result = {
        'db_path': db_path,
        'variants_inserted': inserted,
        'variants_skipped': skipped,
        'flagged_inserted': flag_inserted,
        'load_timestamp': datetime.now().isoformat()
    }

    logger.info(f"[LOAD] Complete. Database: {db_path}")
    return load_result


# ── PostgreSQL Loader (production) ──────────────────────────────────────────

def load_postgresql(clean_df: pd.DataFrame,
                    flagged_df: pd.DataFrame,
                    report: dict,
                    host: str = 'localhost',
                    port: int = 5432,
                    database: str = 'genomics_db',
                    user: str = 'postgres',
                    password: str = '') -> dict:
    """
    Load cleaned variant data into PostgreSQL.
    Requires: pip install psycopg2-binary
    
    Setup PostgreSQL locally:
        createdb genomics_db
        psql genomics_db
    """
    try:
        import psycopg2
        from psycopg2.extras import execute_values
    except ImportError:
        raise ImportError(
            "psycopg2 not installed. Run: pip install psycopg2-binary\n"
            "Then set up PostgreSQL and create a database called 'genomics_db'"
        )

    logger.info(f"[LOAD-PG] Connecting to PostgreSQL: {host}:{port}/{database}")

    conn = psycopg2.connect(
        host=host, port=port, database=database, user=user, password=password
    )
    cursor = conn.cursor()

    # Create table (PostgreSQL syntax)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS variants (
            id                    SERIAL PRIMARY KEY,
            variant_id            TEXT UNIQUE NOT NULL,
            gene_symbol           TEXT NOT NULL,
            chromosome            TEXT NOT NULL,
            position              INTEGER NOT NULL,
            hgvs_notation         TEXT,
            variant_type          TEXT,
            clinical_significance TEXT,
            consequence           TEXT,
            gnomad_af             FLOAT,
            clinvar_id            TEXT,
            review_status         TEXT,
            submitter             TEXT,
            quality_flags         TEXT,
            hgvs_valid            BOOLEAN,
            transform_timestamp   TIMESTAMP,
            load_timestamp        TIMESTAMP DEFAULT NOW()
        );
    """)
    conn.commit()

    # Bulk insert using execute_values for efficiency
    load_df = clean_df[[c for c in LOAD_COLUMNS if c in clean_df.columns]].copy()
    load_df['load_timestamp'] = datetime.now()

    cols = list(load_df.columns)
    values = [tuple(row) for _, row in load_df.iterrows()]

    execute_values(
        cursor,
        f"INSERT INTO variants ({', '.join(cols)}) VALUES %s ON CONFLICT (variant_id) DO NOTHING",
        values
    )
    conn.commit()

    inserted = cursor.rowcount
    conn.close()

    logger.info(f"[LOAD-PG] Inserted {inserted} records into PostgreSQL")
    return {'inserted': inserted, 'database': database}
