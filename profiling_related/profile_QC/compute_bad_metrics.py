#!/opt/homebrew/bin/python3.9
"""Compute QC metrics for the bad-pot profiles and append to qc_metrics_all.csv."""

import csv
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import profile_functions as pf

HOME = Path.home()
QC_ROOT = (HOME / 'Documents/Global-Pot-Project/profiling_related/profile_QC')
METRICS_PATH = QC_ROOT / 'qc_metrics_all.csv'

BAD_PROFILES = Path(__file__).resolve().parent / 'bad_profiles/profiles'

csvs = sorted(BAD_PROFILES.glob('*_symmetrizedprofile.csv'))
print(f'Computing metrics for {len(csvs)} bad profiles')

rows = []
for f in csvs:
    with open(f) as fh:
        data = list(csv.DictReader(fh))
    gpp_no = data[0]['gpp_no']
    x = np.array([float(r['x']) for r in data])
    y = np.array([float(r['y']) for r in data])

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

bad_df = pd.DataFrame(rows)
existing = pd.read_csv(METRICS_PATH)
combined = pd.concat([existing, bad_df], ignore_index=True)
combined = combined.drop_duplicates(subset='gpp_no', keep='last')
combined.to_csv(METRICS_PATH, index=False)

print(f'Added {len(bad_df)} bad-pot rows')
print(f'Total in {METRICS_PATH.name}: {len(combined)}')
