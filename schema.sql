-- ============================================================
-- OMICS ETL Pipeline — Database Schema
-- Compatible with both SQLite and PostgreSQL
-- ============================================================

-- Clean variants table
-- Stores all records that passed ETL validation
CREATE TABLE IF NOT EXISTS variants (
    id                    SERIAL PRIMARY KEY,          -- INTEGER PRIMARY KEY AUTOINCREMENT in SQLite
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
    pipeline_version      TEXT,
    load_timestamp        TIMESTAMP DEFAULT NOW()
);

-- Flagged variants table
-- Stores records with critical data quality issues for manual review
CREATE TABLE IF NOT EXISTS flagged_variants (
    id                          SERIAL PRIMARY KEY,
    variant_id                  TEXT,
    gene_symbol                 TEXT,
    chromosome                  TEXT,
    position                    FLOAT,
    hgvs_notation               TEXT,
    variant_type                TEXT,
    clinical_significance       TEXT,
    quality_flags               TEXT,
    flag_missing_gene           BOOLEAN,
    flag_missing_position       BOOLEAN,
    flag_missing_classification BOOLEAN,
    flag_invalid_chromosome     TEXT,
    flagged_at                  TIMESTAMP DEFAULT NOW()
);

-- ETL run log
-- Tracks every pipeline execution for audit purposes
CREATE TABLE IF NOT EXISTS etl_run_log (
    id                  SERIAL PRIMARY KEY,
    run_timestamp       TIMESTAMP,
    source_file         TEXT,
    input_records       INTEGER,
    clean_records       INTEGER,
    flagged_records     INTEGER,
    duplicates_removed  INTEGER,
    pipeline_version    TEXT
);

-- ── Useful queries ────────────────────────────────────────────────────────

-- Count variants by clinical significance
-- SELECT clinical_significance, COUNT(*) as count
-- FROM variants
-- GROUP BY clinical_significance
-- ORDER BY count DESC;

-- Find all pathogenic variants with gnomAD AF < 0.001
-- SELECT variant_id, gene_symbol, chromosome, position, gnomad_af
-- FROM variants
-- WHERE clinical_significance = 'Pathogenic'
-- AND gnomad_af < 0.001;

-- Review flagged records that are missing gene symbol
-- SELECT * FROM flagged_variants
-- WHERE flag_missing_gene = TRUE;

-- Check ETL run history
-- SELECT * FROM etl_run_log ORDER BY run_timestamp DESC;
