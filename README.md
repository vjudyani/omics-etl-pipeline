# OMICS ETL Pipeline

**End-to-end ETL pipeline for clinical genomic variant data processing**

Built using Python, Pandas, SQLite, and PostgreSQL — designed to mirror real-world clinical genomics data engineering workflows following ACMG/AMP annotation standards.

---

## Pipeline Overview

```
Raw Data (CSV/TSV)
      │
      ▼
┌─────────────┐
│   EXTRACT   │  Load → Validate structure → Profile raw data
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  TRANSFORM  │  Deduplicate → Standardize → Validate → Flag
└──────┬──────┘
       │
       ├──────────────────────┐
       ▼                      ▼
  Clean Records          Flagged Records
  (pass QC)              (held for review)
       │
       ▼
┌─────────────┐
│    LOAD     │  SQLite (default) or PostgreSQL (production)
└──────┬──────┘
       │
       ▼
┌─────────────┐
│   REPORT    │  Visualizations + Audit Trail + JSON run log
└─────────────┘
```

---

## What It Does

### Extract
- Loads raw genomic variant data from CSV or TSV files
- Validates required column presence before proceeding
- Profiles raw dataset: missing values, duplicates, data types
- Documents original state before any transformation

### Transform
- Removes exact duplicate records
- Standardizes chromosome naming (`1` → `chr1`, `chrX` preserved)
- Normalizes clinical significance to ClinVar controlled vocabulary (`pathogenic` → `Pathogenic`, `PATHOGENIC` → `Pathogenic`)
- Standardizes submitter names to title case
- Validates HGVS notation format via regex
- Validates gnomAD allele frequency range [0, 1]
- Flags records with critical missing data (missing gene, position, or invalid chromosome)
- Separates clean records from flagged records — never deletes, always documents

### Load
- **SQLite** (default): No setup required, great for development and testing
- **PostgreSQL** (production): Full support via `psycopg2`, bulk insert using `execute_values`
- Prevents duplicate loads with `INSERT OR IGNORE` / `ON CONFLICT DO NOTHING`
- Logs every ETL run to `etl_run_log` table for audit purposes

### Report
- Pipeline summary funnel chart (record flow)
- Data quality heatmap (missing data by column)
- Flag breakdown visualization
- Variant distribution plots (clinical significance, variant type, gnomAD AF)
- CSV audit trail of all records with QC status
- JSON run report with full pipeline metrics

---

## Results

| Stage | Records |
|---|---|
| Raw input | 310 |
| After deduplication | 300 |
| Clean (loaded) | 280 |
| Flagged (held for review) | 20 |
| Duplicates removed | 10 |
| HGVS valid | 287 |

---

## Project Structure

```
omics-etl-pipeline/
├── scripts/
│   ├── pipeline.py          # Main orchestrator — run this
│   ├── generate_data.py     # Simulated ClinVar-style dataset generator
│   ├── extract.py           # Extract phase: load + profile raw data
│   ├── transform.py         # Transform phase: clean + validate + flag
│   ├── load.py              # Load phase: SQLite + PostgreSQL loaders
│   └── report.py            # Visualization + audit trail generation
├── sql/
│   └── schema.sql           # Database schema + example queries
├── data/
│   └── raw_variants.csv     # Generated on first run
├── output/
│   ├── cleaned/
│   │   ├── clean_variants.csv
│   │   └── flagged_variants.csv
│   ├── reports/
│   │   ├── pipeline_summary.png
│   │   ├── data_quality.png
│   │   ├── variant_distributions.png
│   │   ├── etl_audit_trail.csv
│   │   └── etl_run_report.json
│   ├── logs/
│   │   └── etl_YYYYMMDD_HHMMSS.log
│   └── variants.db          # SQLite database
└── README.md
```

---

## Quick Start

```bash
# Clone the repo
git clone https://github.com/vjudyani/omics-etl-pipeline.git
cd omics-etl-pipeline

# Install dependencies
pip install -r requirements.txt

# Run with simulated data (no setup needed)
cd scripts
python pipeline.py

# Run with your own data
python pipeline.py --input path/to/your/variants.csv

# Run with PostgreSQL (requires setup — see below)
python pipeline.py --use-postgres
```

---

## PostgreSQL Setup

```bash
# Install PostgreSQL
# macOS: brew install postgresql
# Ubuntu: sudo apt install postgresql

# Create database
createdb genomics_db

# Run schema
psql genomics_db < sql/schema.sql

# Run pipeline
python pipeline.py --use-postgres
```

Update the `pg_config` in `pipeline.py` with your credentials.

---

## Data Quality Strategy

This pipeline follows the principle: **flag and escalate, never guess.**

| Issue | Action |
|---|---|
| Missing gene symbol | Flag → `MISSING_GENE` → hold for review |
| Missing position | Flag → `MISSING_POSITION` → hold for review |
| Invalid chromosome | Attempt standardization → if unresolvable, flag |
| Inconsistent clinical significance | Normalize to ClinVar vocabulary → if unresolvable, flag |
| Invalid HGVS | Flag as `INVALID_HGVS` → load anyway (non-critical) |
| Duplicate records | Remove automatically → log count |

All flagged records are saved to `flagged_variants.csv` and `flagged_variants` database table for downstream manual review.

---

## Tools & Technologies

| Tool | Purpose |
|---|---|
| Python 3.x | Core pipeline language |
| Pandas | Data loading, profiling, transformation |
| NumPy | Numerical operations |
| Matplotlib | Visualization |
| SQLite | Development database (no setup required) |
| PostgreSQL + psycopg2 | Production database |
| Regex | HGVS notation validation |
| Logging | Full pipeline audit trail |

---

## Genomic Standards Applied

- **ACMG/AMP** classification vocabulary for clinical significance
- **HGVS** nomenclature format validation
- **ClinVar** controlled vocabulary for variant classification
- **gnomAD** allele frequency range validation
- **UCSC** chromosome naming convention (`chr1`, `chrX`, etc.)

---

## Author

**Vedika Jeswani Judyani**  
MS Bioinformatics, Genomics Specialization | University of North Carolina at Charlotte  
[github.com/vjudyani](https://github.com/vjudyani) | [linkedin.com/in/vedika-judyani](https://linkedin.com/in/vedika-judyani)
