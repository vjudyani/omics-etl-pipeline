"""
report.py
Generates ETL pipeline summary reports and visualizations.
Produces quality control plots and a CSV audit trail.
"""

import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np
import json
import os
import logging
from datetime import datetime

logger = logging.getLogger(__name__)


def generate_report(raw_profile: dict,
                    transform_report: dict,
                    load_result: dict,
                    clean_df: pd.DataFrame,
                    flagged_df: pd.DataFrame,
                    output_dir: str = '../output') -> None:
    """Generate all ETL reports and visualizations."""

    os.makedirs(output_dir, exist_ok=True)
    os.makedirs(f'{output_dir}/reports', exist_ok=True)

    _save_json_report(raw_profile, transform_report, load_result, output_dir)
    _plot_pipeline_summary(raw_profile, transform_report, output_dir)
    _plot_data_quality(clean_df, flagged_df, output_dir)
    _plot_variant_distributions(clean_df, output_dir)
    _save_audit_trail(clean_df, flagged_df, output_dir)

    logger.info(f"[REPORT] All reports saved to {output_dir}/reports/")


def _save_json_report(raw_profile, transform_report, load_result, output_dir):
    report = {
        'pipeline': 'OMICS ETL Pipeline v1.0.0',
        'run_timestamp': datetime.now().isoformat(),
        'extraction': raw_profile,
        'transformation': transform_report,
        'load': load_result
    }
    path = f'{output_dir}/reports/etl_run_report.json'
    with open(path, 'w') as f:
        json.dump(report, f, indent=2, default=str)
    logger.info(f"[REPORT] JSON report saved: {path}")


def _plot_pipeline_summary(raw_profile, transform_report, output_dir):
    """Funnel chart showing record flow through ETL stages."""
    fig, axes = plt.subplots(1, 2, figsize=(14, 6))
    fig.suptitle('OMICS ETL Pipeline — Run Summary', fontsize=14, fontweight='bold', y=1.01)

    # Left: Record flow funnel
    ax = axes[0]
    stages = ['Raw Input', 'After Dedup', 'Clean Records', 'Flagged Records']
    counts = [
        transform_report['input_records'],
        transform_report['after_dedup'],
        transform_report['clean_records'],
        transform_report['flagged_records'],
    ]
    colors = ['#4C72B0', '#55A868', '#27AE60', '#E74C3C']
    bars = ax.barh(stages[::-1], counts[::-1], color=colors[::-1], edgecolor='white', height=0.5)
    for bar, count in zip(bars, counts[::-1]):
        ax.text(bar.get_width() + 1, bar.get_y() + bar.get_height()/2,
                f'{count:,}', va='center', fontsize=10, fontweight='bold')
    ax.set_xlabel('Number of Records')
    ax.set_title('Record Flow Through ETL Stages', fontweight='bold')
    ax.set_xlim(0, max(counts) * 1.15)
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)

    # Right: Data quality issues
    ax2 = axes[1]
    issues = {
        'Duplicates\nRemoved': transform_report['duplicates_removed'],
        'Invalid\nHGVS': transform_report['hgvs_invalid'],
        'Classification\nUnresolved': transform_report['classification_unresolved'],
        'Flagged\nRecords': transform_report['flagged_records'],
    }
    bars2 = ax2.bar(issues.keys(), issues.values(),
                    color=['#E67E22', '#E74C3C', '#9B59B6', '#C0392B'],
                    edgecolor='white', width=0.5)
    for bar in bars2:
        ax2.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.3,
                 f'{int(bar.get_height())}', ha='center', fontsize=10, fontweight='bold')
    ax2.set_ylabel('Count')
    ax2.set_title('Data Quality Issues Identified', fontweight='bold')
    ax2.spines['top'].set_visible(False)
    ax2.spines['right'].set_visible(False)

    plt.tight_layout()
    path = f'{output_dir}/reports/pipeline_summary.png'
    plt.savefig(path, dpi=150, bbox_inches='tight')
    plt.close()
    logger.info(f"[REPORT] Pipeline summary plot saved: {path}")


def _plot_data_quality(clean_df, flagged_df, output_dir):
    """Missing data heatmap and flag breakdown."""
    fig, axes = plt.subplots(1, 2, figsize=(14, 5))

    # Left: Missing data heatmap for clean records
    ax = axes[0]
    check_cols = ['gene_symbol', 'chromosome', 'position', 'hgvs_notation',
                  'clinical_significance', 'gnomad_af', 'clinvar_id', 'submitter']
    missing_pct = clean_df[check_cols].isnull().mean() * 100
    colors_heat = ['#27AE60' if v == 0 else '#F39C12' if v < 10 else '#E74C3C'
                   for v in missing_pct.values]
    ax.barh(check_cols, missing_pct.values, color=colors_heat, edgecolor='white')
    ax.set_xlabel('% Missing')
    ax.set_title('Missing Data in Clean Records', fontweight='bold')
    ax.axvline(x=5, color='gray', linestyle='--', alpha=0.5, label='5% threshold')
    ax.legend()
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)

    # Right: Flag breakdown in flagged records
    ax2 = axes[1]
    if len(flagged_df) > 0:
        flag_cols = ['flag_missing_gene', 'flag_missing_position',
                     'flag_missing_classification', 'flag_invalid_chromosome']
        flag_counts = {col.replace('flag_', '').replace('_', '\n'): flagged_df[col].sum()
                       for col in flag_cols if col in flagged_df.columns}
        ax2.bar(flag_counts.keys(), flag_counts.values(),
                color='#E74C3C', edgecolor='white', alpha=0.85)
        ax2.set_ylabel('Count')
        ax2.set_title(f'Flag Breakdown ({len(flagged_df)} Flagged Records)', fontweight='bold')
        ax2.spines['top'].set_visible(False)
        ax2.spines['right'].set_visible(False)
    else:
        ax2.text(0.5, 0.5, 'No flagged records', ha='center', va='center',
                 transform=ax2.transAxes, fontsize=12, color='green')
        ax2.set_title('Flagged Records', fontweight='bold')

    plt.tight_layout()
    path = f'{output_dir}/reports/data_quality.png'
    plt.savefig(path, dpi=150, bbox_inches='tight')
    plt.close()
    logger.info(f"[REPORT] Data quality plot saved: {path}")


def _plot_variant_distributions(clean_df, output_dir):
    """Distribution plots of clean data."""
    fig, axes = plt.subplots(1, 3, figsize=(16, 5))
    fig.suptitle('Clean Dataset — Variant Distributions', fontsize=13, fontweight='bold')

    colors = plt.cm.Set2.colors

    # Clinical significance
    ax = axes[0]
    if 'clinical_significance' in clean_df.columns:
        sig_counts = clean_df['clinical_significance'].value_counts()
        sig_colors = {'Pathogenic': '#E74C3C', 'Likely_pathogenic': '#E67E22',
                      'Uncertain_significance': '#F1C40F', 'Likely_benign': '#2ECC71',
                      'Benign': '#27AE60'}
        bar_colors = [sig_colors.get(k, '#95A5A6') for k in sig_counts.index]
        sig_counts.plot(kind='bar', ax=ax, color=bar_colors, edgecolor='white')
        ax.set_title('Clinical Significance', fontweight='bold')
        ax.set_xlabel('')
        ax.set_ylabel('Count')
        ax.tick_params(axis='x', rotation=30)
        ax.spines['top'].set_visible(False)
        ax.spines['right'].set_visible(False)

    # Variant type
    ax2 = axes[1]
    if 'variant_type' in clean_df.columns:
        type_counts = clean_df['variant_type'].value_counts()
        wedges, texts, autotexts = ax2.pie(
            type_counts.values,
            labels=type_counts.index,
            autopct='%1.1f%%',
            colors=list(colors[:len(type_counts)]),
            startangle=90
        )
        ax2.set_title('Variant Types', fontweight='bold')

    # gnomAD AF distribution
    ax3 = axes[2]
    if 'gnomad_af' in clean_df.columns:
        af_data = clean_df['gnomad_af'].dropna()
        ax3.hist(af_data, bins=30, color='#4C72B0', edgecolor='white', alpha=0.8)
        ax3.set_xlabel('gnomAD Allele Frequency')
        ax3.set_ylabel('Count')
        ax3.set_title('gnomAD AF Distribution', fontweight='bold')
        ax3.axvline(x=0.01, color='red', linestyle='--', alpha=0.7, label='AF=0.01')
        ax3.legend()
        ax3.spines['top'].set_visible(False)
        ax3.spines['right'].set_visible(False)

    plt.tight_layout()
    path = f'{output_dir}/reports/variant_distributions.png'
    plt.savefig(path, dpi=150, bbox_inches='tight')
    plt.close()
    logger.info(f"[REPORT] Variant distribution plots saved: {path}")


def _save_audit_trail(clean_df, flagged_df, output_dir):
    """Save CSV audit trail of all records with QC status."""
    clean_df['etl_status'] = 'LOADED'
    flagged_df['etl_status'] = 'FLAGGED'

    audit = pd.concat([clean_df, flagged_df], ignore_index=True)
    audit_cols = ['variant_id', 'gene_symbol', 'chromosome', 'position',
                  'clinical_significance', 'quality_flags', 'etl_status', 'transform_timestamp']
    audit = audit[[c for c in audit_cols if c in audit.columns]]

    path = f'{output_dir}/reports/etl_audit_trail.csv'
    audit.to_csv(path, index=False)
    logger.info(f"[REPORT] Audit trail saved: {path} ({len(audit)} records)")
