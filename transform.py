"""
transform.py
Transform phase of the ETL pipeline.
Cleans, standardizes, validates, and flags genomic variant data.
Follows ACMG/AMP annotation standards and HGVS nomenclature conventions.
"""

import pandas as pd
import numpy as np
import logging
import re
from datetime import datetime

logger = logging.getLogger(__name__)

# ── Controlled vocabularies ──────────────────────────────────────────────────

VALID_CLASSIFICATIONS = {
    'pathogenic': 'Pathogenic',
    'likely pathogenic': 'Likely_pathogenic',
    'uncertain significance': 'Uncertain_significance',
    'likely benign': 'Likely_benign',
    'benign': 'Benign',
}

VALID_VARIANT_TYPES = ['SNV', 'deletion', 'insertion', 'duplication', 'indel']

VALID_CHROMOSOMES = (
    [f'chr{i}' for i in range(1, 23)] + ['chrX', 'chrY', 'chrM']
)

GNOMAD_AF_MAX = 1.0
GNOMAD_AF_MIN = 0.0

# ── Standardization functions ────────────────────────────────────────────────

def standardize_chromosome(chrom_val) -> str:
    """Normalize chromosome names to UCSC format (e.g., '1' -> 'chr1')."""
    if pd.isna(chrom_val):
        return None
    chrom = str(chrom_val).strip()
    if not chrom.startswith('chr'):
        chrom = f'chr{chrom}'
    return chrom if chrom in VALID_CHROMOSOMES else None


def standardize_classification(sig_val) -> str:
    """Normalize clinical significance to controlled ClinVar vocabulary."""
    if pd.isna(sig_val):
        return None
    key = str(sig_val).strip().lower()
    return VALID_CLASSIFICATIONS.get(key, None)


def standardize_submitter(submitter_val) -> str:
    """Normalize submitter names to title case."""
    if pd.isna(submitter_val):
        return None
    return str(submitter_val).strip().title()


def validate_hgvs(hgvs_val) -> bool:
    """Basic HGVS format validation (NM_xxxxxx.x:c.xxxX>X)."""
    if pd.isna(hgvs_val):
        return False
    pattern = r'^NM_\d+\.\d+:c\.\d+[ATCG]>[ATCG]$'
    return bool(re.match(pattern, str(hgvs_val).strip()))


def validate_gnomad_af(af_val) -> bool:
    """Validate allele frequency is within expected range [0, 1]."""
    if pd.isna(af_val):
        return True  # Missing AF is acceptable — not an error
    return GNOMAD_AF_MIN <= float(af_val) <= GNOMAD_AF_MAX


# ── Core transform function ──────────────────────────────────────────────────

def transform(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """
    Main transform function.
    Returns:
        clean_df   : records that passed all validation
        flagged_df : records with unresolvable issues
        report     : summary statistics of transformation
    """
    logger.info(f"[TRANSFORM] Starting transformation on {len(df)} records")
    df = df.copy()

    transform_log = []

    # ── Step 1: Remove exact duplicates ─────────────────────────────────────
    original_count = len(df)
    df = df.drop_duplicates()
    dupes_removed = original_count - len(df)
    transform_log.append(f"Removed {dupes_removed} exact duplicate rows")
    logger.info(f"[TRANSFORM] Removed {dupes_removed} duplicates → {len(df)} records remain")

    # ── Step 2: Standardize chromosome format ────────────────────────────────
    df['chromosome_original'] = df['chromosome']
    df['chromosome'] = df['chromosome'].apply(standardize_chromosome)
    invalid_chrom = df['chromosome'].isna() & df['chromosome_original'].notna()
    transform_log.append(f"Standardized chromosome format; {invalid_chrom.sum()} unresolvable")

    # ── Step 3: Standardize clinical significance ────────────────────────────
    df['clinical_significance_original'] = df['clinical_significance']
    df['clinical_significance'] = df['clinical_significance'].apply(standardize_classification)
    sig_resolved = df['clinical_significance'].notna().sum()
    transform_log.append(f"Standardized clinical significance: {sig_resolved} resolved")

    # ── Step 4: Standardize submitter names ──────────────────────────────────
    df['submitter'] = df['submitter'].apply(standardize_submitter)

    # ── Step 5: Validate HGVS notation ──────────────────────────────────────
    df['hgvs_valid'] = df['hgvs_notation'].apply(validate_hgvs)
    invalid_hgvs = (~df['hgvs_valid']).sum()
    transform_log.append(f"HGVS validation: {df['hgvs_valid'].sum()} valid, {invalid_hgvs} invalid/missing")

    # ── Step 6: Validate gnomAD allele frequency ────────────────────────────
    df['gnomad_af_valid'] = df['gnomad_af'].apply(validate_gnomad_af)

    # ── Step 7: Flag records with critical missing data ──────────────────────
    df['flag_missing_gene'] = df['gene_symbol'].isna()
    df['flag_missing_position'] = df['position'].isna()
    df['flag_missing_classification'] = df['clinical_significance'].isna()
    df['flag_invalid_chromosome'] = df['chromosome'].isna()

    df['quality_flags'] = df.apply(_build_flag_string, axis=1)
    df['is_flagged'] = df['quality_flags'] != ''

    # ── Step 8: Add transform metadata ──────────────────────────────────────
    df['transform_timestamp'] = datetime.now().isoformat()
    df['pipeline_version'] = '1.0.0'

    # ── Step 9: Split into clean vs flagged ─────────────────────────────────
    # Critical flags that prevent loading: missing gene, missing position, invalid chromosome
    critical_flag = (
        df['flag_missing_gene'] |
        df['flag_missing_position'] |
        df['flag_invalid_chromosome']
    )

    clean_df = df[~critical_flag].copy()
    flagged_df = df[critical_flag].copy()

    logger.info(f"[TRANSFORM] Clean records: {len(clean_df)}")
    logger.info(f"[TRANSFORM] Flagged records (held for review): {len(flagged_df)}")

    report = {
        'input_records': original_count,
        'after_dedup': original_count - dupes_removed,
        'clean_records': len(clean_df),
        'flagged_records': len(flagged_df),
        'duplicates_removed': dupes_removed,
        'hgvs_valid': int(df['hgvs_valid'].sum()),
        'hgvs_invalid': int(invalid_hgvs),
        'classification_resolved': int(sig_resolved),
        'classification_unresolved': int(df['clinical_significance'].isna().sum()),
        'transform_log': transform_log,
        'transform_timestamp': datetime.now().isoformat(),
    }

    return clean_df, flagged_df, report


def _build_flag_string(row) -> str:
    """Build a pipe-separated flag string for a record."""
    flags = []
    if row['flag_missing_gene']:
        flags.append('MISSING_GENE')
    if row['flag_missing_position']:
        flags.append('MISSING_POSITION')
    if row['flag_missing_classification']:
        flags.append('MISSING_CLASSIFICATION')
    if row['flag_invalid_chromosome']:
        flags.append('INVALID_CHROMOSOME')
    if not row['hgvs_valid']:
        flags.append('INVALID_HGVS')
    if not row['gnomad_af_valid']:
        flags.append('INVALID_GNOMAD_AF')
    return '|'.join(flags)
