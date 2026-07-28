#!/opt/homebrew/bin/python3.9
"""Re-profile the 675 known-bad pots so QC metrics can be computed.

Saves profiles to profile_QC/bad_profiles/profiles/ — a permanent
home alongside the labelled composites.
"""

import csv
import sys
from pathlib import Path

import numpy as np
from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import profile_functions as pf

HOME = Path.home()
MASKS_DIR = (HOME / 'Library/CloudStorage/OneDrive-ImperialCollegeLondon'
             / 'Global Pot Project  Master/images/derived/segmented')

BAD_ROOT = Path(__file__).resolve().parent / 'bad_profiles'
BAD_DIRS = [BAD_ROOT / 'identify', BAD_ROOT / 'do not identify']
PROFILES_OUT = BAD_ROOT / 'profiles'
PROFILES_OUT.mkdir(parents=True, exist_ok=True)

# Collect bad gpp_nos
bad_names = set()
for d in BAD_DIRS:
    for bucket in sorted(p for p in d.iterdir() if p.is_dir()):
        for f in bucket.iterdir():
            if f.suffix.lower() in {'.jpg', '.jpeg', '.png'}:
                bad_names.add(f.stem)

bad_names = sorted(bad_names)
print(f'Bad pots to profile: {len(bad_names)}')
print(f'Output: {PROFILES_OUT}')
print()

n_ok = 0
n_fail = 0

for i, gpp_no in enumerate(bad_names, 1):
    mask_path = MASKS_DIR / f'{gpp_no}.png'
    if not mask_path.exists():
        print(f'[{i}/{len(bad_names)}] {gpp_no} SKIP (no mask)')
        n_fail += 1
        continue

    try:
        raw_x, raw_y = pf.contour_from_mask(str(mask_path), n_points=750)
        if raw_x is None:
            print(f'[{i}/{len(bad_names)}] {gpp_no} SKIP (no contour)')
            n_fail += 1
            continue
        sym_x, sym_y = pf.symmetrize_profile(raw_x, raw_y)
        if sym_x is None:
            print(f'[{i}/{len(bad_names)}] {gpp_no} SKIP (symmetrize failed)')
            n_fail += 1
            continue
    except Exception as e:
        print(f'[{i}/{len(bad_names)}] {gpp_no} ERROR: {e}')
        n_fail += 1
        continue

    csv_path = PROFILES_OUT / f'{gpp_no}_symmetrizedprofile.csv'
    with open(csv_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['gpp_no', 'x', 'y', 'point_order'])
        for j, (px, py) in enumerate(zip(sym_x, sym_y)):
            writer.writerow([gpp_no, f'{px:.6f}', f'{py:.6f}', j])

    n_ok += 1
    if i % 100 == 0:
        print(f'[{i}/{len(bad_names)}] {n_ok} ok, {n_fail} failed')

print(f'\nDone: {n_ok} profiled, {n_fail} failed')
