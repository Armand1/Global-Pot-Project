#!/usr/bin/env python3
"""
approve_profiles.py — Commit approved Phase 2 profiles to master data files.

For each pot where auto_status=pass AND not manually rejected:
  - Reads {gpp_no}_final.csv (250-point symmetrized+aligned profile)
  - Appends to data/gpp_master_profiles.parquet

Also updates data/pipeline_status.parquet with full metrics + final status
for all pots in the batch (pass / fail / rejected).

Usage:
    python scripts/approve_profiles.py --batch /path/to/local/staging/batch_001
"""

import argparse
import csv
import json
import sys
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

# ── Paths relative to repo root ───────────────────────────────────────────────

REPO_ROOT = Path(__file__).resolve().parent.parent
MASTER_PROFILES = REPO_ROOT / 'data' / 'gpp_master_profiles.parquet'
PIPELINE_STATUS = REPO_ROOT / 'data' / 'pipeline_status.parquet'

# ── Helpers ───────────────────────────────────────────────────────────────────

def load_status_csv(batch_folder: Path) -> dict:
    """Returns dict: gpp_no -> row dict from pipeline_status_batch.csv."""
    status_csv = batch_folder / 'pipeline_status_batch.csv'
    if not status_csv.exists():
        print(f'ERROR: pipeline_status_batch.csv not found in {batch_folder}')
        sys.exit(1)
    rows = {}
    with open(status_csv, newline='') as f:
        for row in csv.DictReader(f):
            rows[row['gpp_no']] = row
    return rows


def load_manual_rejections(batch_folder: Path) -> set:
    """Returns set of gpp_nos that were manually rejected."""
    rej_file = batch_folder / 'manual_rejections.json'
    if not rej_file.exists():
        return set()
    with open(rej_file) as f:
        data = json.load(f)
    return {k for k, v in data.items() if v == 'rejected'}


def read_final_csv(path: Path) -> pd.DataFrame:
    """Read a {gpp_no}_final.csv and return a DataFrame with correct dtypes."""
    df = pd.read_csv(path)
    df['x'] = df['x'].astype('float32')
    df['y'] = df['y'].astype('float32')
    df['point_order'] = df['point_order'].astype('int16')
    return df[['gpp_no', 'x', 'y', 'point_order']]


def load_or_create_pipeline_status() -> pd.DataFrame:
    """Load existing pipeline_status.parquet or create empty frame."""
    if PIPELINE_STATUS.exists():
        return pd.read_parquet(PIPELINE_STATUS)
    return pd.DataFrame(columns=[
        'gpp_no', 'batch_name', 'date_processed',
        'mask_coverage', 'mask_n_components', 'contour_curvature',
        'contour_failed', 'auto_status', 'final_status',
    ])


def coerce_status_types(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure consistent dtypes for pipeline_status."""
    float_cols = ['mask_coverage', 'contour_curvature']
    int_cols   = ['mask_n_components']
    bool_cols  = ['contour_failed']
    for c in float_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors='coerce').astype('float32')
    for c in int_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors='coerce').astype('Int16')
    for c in bool_cols:
        if c in df.columns:
            df[c] = df[c].map(lambda v: str(v).lower() in ('true', '1', 'yes'))
    return df

# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description='Approve profiling batch and commit to master data files.'
    )
    parser.add_argument(
        '--batch', required=True, type=Path,
        help='Path to local staging batch folder (e.g. .../batch_001)'
    )
    args = parser.parse_args()

    batch_folder = args.batch.resolve()
    if not batch_folder.is_dir():
        print(f'ERROR: folder not found: {batch_folder}')
        sys.exit(1)

    # ── Load status and rejections ────────────────────────────────────────────
    status_rows = load_status_csv(batch_folder)
    manual_rejections = load_manual_rejections(batch_folder)
    batch_name = next(iter(status_rows.values()), {}).get('batch_name', batch_folder.name)

    print(f'Batch:            {batch_name}')
    print(f'Pots in batch:    {len(status_rows)}')
    print(f'Manual rejections:{len(manual_rejections)}')

    # ── Determine final status for each pot ───────────────────────────────────
    approved_gpp_nos = []
    final_statuses   = {}  # gpp_no -> final_status string

    for gpp_no, row in status_rows.items():
        auto_status = row.get('auto_status', 'fail')
        if gpp_no in manual_rejections:
            final_statuses[gpp_no] = 'rejected'
        elif auto_status == 'pass':
            final_csv = batch_folder / f'{gpp_no}_final.csv'
            if final_csv.exists():
                approved_gpp_nos.append(gpp_no)
                final_statuses[gpp_no] = 'pass'
            else:
                # Phase 2 not yet run, or file was deleted
                final_statuses[gpp_no] = 'fail'
        else:
            final_statuses[gpp_no] = 'fail'

    n_approved  = len(approved_gpp_nos)
    n_failed    = sum(1 for v in final_statuses.values() if v == 'fail')
    n_rejected  = sum(1 for v in final_statuses.values() if v == 'rejected')

    print(f'\nApproved (pass + final CSV present): {n_approved}')
    print(f'Failed (auto or missing final CSV):  {n_failed}')
    print(f'Manually rejected:                   {n_rejected}')

    if n_approved == 0:
        print('\nNothing to append. Exiting.')
        sys.exit(0)

    # ── Load approved final CSVs ──────────────────────────────────────────────
    print(f'\nLoading {n_approved} final profile CSVs...')
    new_profile_frames = []
    for gpp_no in approved_gpp_nos:
        final_csv = batch_folder / f'{gpp_no}_final.csv'
        try:
            df = read_final_csv(final_csv)
            if len(df) != 250:
                print(f'  WARNING: {gpp_no} has {len(df)} points (expected 250) — skipping')
                final_statuses[gpp_no] = 'fail'
                continue
            new_profile_frames.append(df)
        except Exception as e:
            print(f'  ERROR reading {gpp_no}_final.csv: {e} — skipping')
            final_statuses[gpp_no] = 'fail'

    actually_appended = len(new_profile_frames)

    # ── Append to master profiles parquet ────────────────────────────────────
    if new_profile_frames:
        new_profiles = pd.concat(new_profile_frames, ignore_index=True)

        if MASTER_PROFILES.exists():
            existing = pd.read_parquet(MASTER_PROFILES)
            # Remove any existing rows for these gpp_nos (re-run safety)
            gpp_set = set(new_profiles['gpp_no'].unique())
            n_overwrite = existing['gpp_no'].isin(gpp_set).sum()
            if n_overwrite:
                print(f'  Overwriting {n_overwrite} existing rows for {len(gpp_set)} pots')
                existing = existing[~existing['gpp_no'].isin(gpp_set)]
            combined = pd.concat([existing, new_profiles], ignore_index=True)
        else:
            combined = new_profiles

        combined.to_parquet(MASTER_PROFILES, index=False)
        print(f'Appended {actually_appended} profiles to {MASTER_PROFILES}')
        print(f'  Master profiles now contains {combined["gpp_no"].nunique()} pots')

    # ── Update pipeline_status.parquet ────────────────────────────────────────
    today = date.today().isoformat()
    new_status_rows = []
    for gpp_no, row in status_rows.items():
        new_status_rows.append({
            'gpp_no':             gpp_no,
            'batch_name':         batch_name,
            'date_processed':     row.get('date_processed', today),
            'mask_coverage':      row.get('mask_coverage'),
            'mask_n_components':  row.get('mask_n_components'),
            'contour_curvature':  row.get('contour_curvature'),
            'contour_failed':     row.get('contour_failed'),
            'auto_status':        row.get('auto_status', 'fail'),
            'final_status':       final_statuses.get(gpp_no, 'fail'),
        })

    new_status_df = pd.DataFrame(new_status_rows)
    new_status_df = coerce_status_types(new_status_df)

    existing_status = load_or_create_pipeline_status()
    # Remove any rows for this batch (re-run safety)
    if len(existing_status) > 0 and 'gpp_no' in existing_status.columns:
        gpp_set = set(new_status_df['gpp_no'].unique())
        existing_status = existing_status[~existing_status['gpp_no'].isin(gpp_set)]

    updated_status = pd.concat([existing_status, new_status_df], ignore_index=True)
    updated_status.to_parquet(PIPELINE_STATUS, index=False)
    print(f'Updated pipeline status: {PIPELINE_STATUS}')
    print(f'  Total pots in status log: {updated_status["gpp_no"].nunique()}')

    # ── Summary ───────────────────────────────────────────────────────────────
    print(f'\n=== Summary ===')
    print(f'  Approved and added to master profiles: {actually_appended}')
    print(f'  Failed (auto):                         {n_failed}')
    print(f'  Manually rejected:                     {n_rejected}')

    print(f'\nRun:')
    print(f'  git add data/ && git commit -m "profiles: add {actually_appended} profiles from {batch_name}"')

if __name__ == '__main__':
    main()
