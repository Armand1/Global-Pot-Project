#!/usr/bin/env python3
"""
start_pipeline.py — one-time script to initialise the profiling pipeline queue.

Reads the manifest, finds all pots with profile_present=False, divides into
batches of BATCH_SIZE, and pushes batch_001.json to Google Drive via rclone
so the Colab notebook can pick it up immediately.

Usage:
    python scripts/start_pipeline.py [--batch-size 1000] [--collection bapd_]

Options:
    --batch-size   Pots per batch (default: 1000)
    --collection   Only include pots with this gpp_no prefix (default: all)
    --dry-run      Print first batch without pushing to Drive
"""

import argparse, json, subprocess
from pathlib import Path
from datetime import date
import pandas as pd

GDRIVE_STAGING = 'gdrive:GPP profiling staging'
MANIFEST = 'data/manifests/originals_manifest.csv'
STATUS_FILE = 'data/pipeline_status.parquet'


def get_pending_pots(collection=None, batch_size=1000):
    manifest = pd.read_csv(MANIFEST, low_memory=False)
    pending = manifest[manifest['profile_present'] == False]['gpp_no'].dropna().tolist()

    # Exclude any already processed
    if Path(STATUS_FILE).exists():
        status = pd.read_parquet(STATUS_FILE)
        done = set(status[status['final_status'] == 'pass']['gpp_no'].tolist())
        pending = [p for p in pending if p not in done]

    if collection:
        pending = [p for p in pending if str(p).startswith(collection)]

    return pending


def make_batches(pending, batch_size):
    return [pending[i:i+batch_size] for i in range(0, len(pending), batch_size)]


def push_batch_to_drive(batch_num, gpp_nos, dry_run=False):
    batch_name = f'batch_{batch_num:03d}'
    payload = {
        'batch_name': batch_name,
        'batch_number': batch_num,
        'date_created': str(date.today()),
        'gpp_nos': gpp_nos,
        'n_pots': len(gpp_nos),
    }

    tmp = Path(f'/tmp/{batch_name}.json')
    with open(tmp, 'w') as f:
        json.dump(payload, f, indent=2)

    print(f'Batch {batch_name}: {len(gpp_nos)} pots')

    if dry_run:
        print(f'[dry-run] Would push to {GDRIVE_STAGING}/next_batch.json')
        print(f'First 5: {gpp_nos[:5]}')
        return

    result = subprocess.run(
        ['rclone', 'copyto', str(tmp), f'{GDRIVE_STAGING}/next_batch.json'],
        capture_output=True, text=True
    )
    if result.returncode != 0:
        print(f'rclone error: {result.stderr}')
    else:
        print(f'Pushed to Google Drive as next_batch.json')

    tmp.unlink()


def save_batch_index(batches):
    """Save the full batch schedule locally for reference."""
    index = {
        f'batch_{i+1:03d}': {
            'n_pots': len(b),
            'gpp_nos': b
        }
        for i, b in enumerate(batches)
    }
    out = Path('data/pipeline_batches.json')
    with open(out, 'w') as f:
        json.dump(index, f)
    print(f'Batch schedule saved to {out} ({len(batches)} batches)')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--batch-size', type=int, default=1000)
    parser.add_argument('--collection', type=str, default=None)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()

    pending = get_pending_pots(args.collection, args.batch_size)
    print(f'Total pending pots: {len(pending):,}')

    batches = make_batches(pending, args.batch_size)
    print(f'Total batches: {len(batches)} × ~{args.batch_size}')

    save_batch_index(batches)
    push_batch_to_drive(1, batches[0], dry_run=args.dry_run)

    print(f'\nNext: open profiling_pipeline.ipynb in Colab and run all cells.')


if __name__ == '__main__':
    main()
