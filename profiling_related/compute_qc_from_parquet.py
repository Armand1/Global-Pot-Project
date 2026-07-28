#!/opt/homebrew/bin/python3.9
"""Compute QC metrics for all profiles in all_profiles.parquet.

Produces qc_metrics_all.csv with metrics derived from profile coordinates
only (no mask needed). This covers oriented + legacy + bad profiles.
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import profile_functions as pf

HOME = Path.home()
GDRIVE_ROOT = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
               / 'My Drive/GPP profiling staging')
PARQUET_PATH = GDRIVE_ROOT / 'all_profiles.parquet'
OUTPUT_PATH = GDRIVE_ROOT / 'qc_metrics_all.csv'

print(f'Reading {PARQUET_PATH}...')
df = pd.read_parquet(PARQUET_PATH)
pots = df.groupby('gpp_no')
n_pots = len(pots)
print(f'{n_pots} pots')

rows = []
for i, (gpp_no, grp) in enumerate(pots, 1):
    grp = grp.sort_values('point_order')
    x = grp['x'].values
    y = grp['y'].values

    try:
        ci = pf.curvature_integral(x, y)
    except Exception:
        ci = float('nan')

    try:
        nwe = pf.n_width_extrema(x, y)
    except Exception:
        nwe = float('nan')

    try:
        chr_ = pf.convex_hull_ratio(x, y)
    except Exception:
        chr_ = float('nan')

    try:
        mo = pf.mouth_offset(x, y)
    except Exception:
        mo = float('nan')

    rows.append({
        'gpp_no': gpp_no,
        'curvature_integral': round(ci, 6) if np.isfinite(ci) else '',
        'n_width_extrema': int(nwe) if np.isfinite(nwe) else '',
        'convex_hull_ratio': round(chr_, 6) if np.isfinite(chr_) else '',
        'mouth_offset': round(mo, 6) if np.isfinite(mo) else '',
    })

    if i % 10000 == 0:
        print(f'  [{i}/{n_pots}]')

out = pd.DataFrame(rows)
out.to_csv(OUTPUT_PATH, index=False)
print(f'\nWritten {len(out)} rows to {OUTPUT_PATH}')
