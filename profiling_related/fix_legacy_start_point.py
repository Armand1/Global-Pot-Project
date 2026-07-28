#!/opt/homebrew/bin/python3.9
"""Rotate all legacy retruncated profiles so point 0 is at top-centre
(x≈0, y=max). Writes to a new folder; originals are not modified."""

import csv
from pathlib import Path

import numpy as np

HOME = Path.home()
GDRIVE_ROOT = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
               / 'My Drive/GPP profiling staging')
LEGACY_DIR = GDRIVE_ROOT / 'retruncated_profiles'
OUTPUT_DIR = GDRIVE_ROOT / 'retruncated_profiles_startfix'
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

csvs = sorted(LEGACY_DIR.glob('*_symmetrizedprofile.csv'))
print(f'Legacy profiles: {len(csvs)}')
print(f'Output folder:   {OUTPUT_DIR}')
print()

n_rotated = 0
n_unchanged = 0
n_failed = 0

for i, f in enumerate(csvs, 1):
    try:
        with open(f) as fh:
            rows = list(csv.DictReader(fh))
        if not rows:
            n_failed += 1
            continue

        gpp_no = rows[0]['gpp_no']
        x = np.array([float(r['x']) for r in rows])
        y = np.array([float(r['y']) for r in rows])

        y_max = np.max(y)
        y_thresh = y_max - 0.1 * (y_max - np.min(y))
        top_mask = y >= y_thresh
        top_idx = np.where(top_mask)[0]
        best = top_idx[np.argmin(np.abs(x[top_idx]))]

        if best != 0:
            x = np.roll(x, -best)
            y = np.roll(y, -best)
            n_rotated += 1
        else:
            n_unchanged += 1

        out_path = OUTPUT_DIR / f.name
        with open(out_path, 'w', newline='') as fh:
            writer = csv.writer(fh)
            writer.writerow(['gpp_no', 'x', 'y', 'point_order'])
            for j, (px, py) in enumerate(zip(x, y)):
                writer.writerow([gpp_no, f'{px:.6f}', f'{py:.6f}', j])

    except Exception as e:
        print(f'  ERROR {f.stem}: {e}')
        n_failed += 1

    if i % 5000 == 0:
        print(f'  [{i}/{len(csvs)}] rotated={n_rotated} unchanged={n_unchanged}')

print()
print(f'Done: {n_rotated} rotated, {n_unchanged} unchanged, {n_failed} failed')
print(f'Total written: {n_rotated + n_unchanged}')
