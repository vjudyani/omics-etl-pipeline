"""
extract.py
Extract phase of the ETL pipeline.
Handles loading raw OMICS data from CSV, TSV, or VCF-style flat files.
Performs initial structural validation before passing to transform.
"""

import pandas as pd
import os
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

REQUIRED_COLUMNS = [
    'variant_id', 'gene_symbol', 'chromosome', 'position',
    'variant_type', 'clinical_significance'
]

def extract(filepath: str) -> pd.DataFrame:
    """
    Load raw variant data from a flat file.
    Supports CSV and TSV formats.
    Returns raw DataFrame with extraction metadata attached.
    """
    logger.info(f"[EXTRACT] Loading data from: {filepath}")

    if not os.path.exists(filepath):
        raise FileNotFoundError(f"Input file not found: {filepath}")

    ext = os.path.splitext(filepath)[1].lower()
    if ext == '.csv':
        df = pd.read_csv(filepath, low_memory=False)
    elif ext in ['.tsv', '.txt']:
        df = pd.read_csv(filepath, sep='\t', low_memory=False)
    else:
        raise ValueError(f"Unsupported file format: {ext}. Use CSV or TSV.")

    logger.info(f"[EXTRACT] Loaded {len(df)} records, {df.shape[1]} columns")

    # Structural validation
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(f"[EXTRACT] Missing required columns: {missing_cols}")

    logger.info(f"[EXTRACT] All required columns present")

    # Attach extraction metadata
    df.attrs['source_file'] = filepath
    df.attrs['extract_timestamp'] = datetime.now().isoformat()
    df.attrs['raw_record_count'] = len(df)

    return df


def profile_raw_data(df: pd.DataFrame) -> dict:
    """
    Profile the raw dataset before transformation.
    Documents original state — important for audit trail.
    """
    profile = {
        'total_records': len(df),
        'total_columns': df.shape[1],
        'missing_values': df.isnull().sum().to_dict(),
        'missing_pct': (df.isnull().sum() / len(df) * 100).round(2).to_dict(),
        'duplicate_rows': int(df.duplicated().sum()),
        'column_dtypes': df.dtypes.astype(str).to_dict(),
        'extract_timestamp': df.attrs.get('extract_timestamp', 'N/A'),
        'source_file': df.attrs.get('source_file', 'N/A'),
    }

    logger.info(f"[EXTRACT] Profile complete:")
    logger.info(f"  Total records: {profile['total_records']}")
    logger.info(f"  Duplicates found: {profile['duplicate_rows']}")
    logger.info(f"  Columns with missing data: "
                f"{sum(1 for v in profile['missing_values'].values() if v > 0)}")

    return profile
