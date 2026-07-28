#!/opt/homebrew/bin/python3.9
"""
run_profiling_oriented.py — Profiling pipeline without batch Procrustes.

Sibling to run_profiling.py. Two changes:
  1. NO batch rotation_only_procrustes step. symmetrize_profile produces
     bilaterally-vertical output by construction; Procrustes was rotating
     it by ±15° toward a drifting batch mean and breaking that.
  2. Composites include a base-detection diagnostic: detected base
     segment in red plus measured slope in degrees printed on the right
     panel. For a correctly oriented profile, slope ≈ 0°.

Outputs to a different staging folder so results can be compared side
by side with run_profiling.py output before committing.

Pipeline per pot:
  1. Contour from mask → 750-point arc-length reparam
  2. Symmetrize (L/R Karcher mean + adaptive truncation + rescale) → 250 pts
  3. Save (no rotation step)

Usage:
    python3 profiling_related/run_profiling_oriented.py
    python3 profiling_related/run_profiling_oriented.py --max-pots 50
    python3 profiling_related/run_profiling_oriented.py --collection bapd_
"""

import argparse
import csv
import gc
import os
import sys
import time
from collections import Counter
from pathlib import Path

import numpy as np
from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parent))
import profile_functions as pf

QC_FIELDS = ['gpp_no', 'mask_lr_asymmetry', 'curvature_integral',
             'n_width_extrema', 'convex_hull_ratio', 'base_slope_deg',
             'mouth_offset']

# ── Paths ──────────────────────────────────────────────────────────────────

HOME = Path.home()
REPO_ROOT = HOME / 'Documents/Global-Pot-Project'
MANIFEST_PATH = REPO_ROOT / 'main_data/originals_manifest.csv'

ONEDRIVE_ROOT = (HOME / 'Library/CloudStorage/OneDrive-ImperialCollegeLondon'
                 / 'Global Pot Project  Master')
MASKS_DIR_LOCAL = HOME / 'Documents/Global-Pot-Project/masks_retrained'
GDRIVE_SEG = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
              / 'My Drive/GPP profiling staging/segmentation_output')
MASKS_DIR_RETRAINED = GDRIVE_SEG / 'masks_retrained'
MASKS_DIR_ORIGINAL = GDRIVE_SEG / 'masks'
MASKS_DIR_ONEDRIVE = ONEDRIVE_ROOT / 'images/derived/segmented'
ORIGINALS_DIR = ONEDRIVE_ROOT / 'images/originals'

# Separate output folders so we can A/B against existing run_profiling.py output
GDRIVE_ROOT = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
               / 'My Drive/GPP profiling staging')
PROFILES_DIR = GDRIVE_ROOT / 'profiles_oriented'
COMPOSITES_DIR = GDRIVE_ROOT / 'profile_composites_oriented'
QC_METRICS_PATH = GDRIVE_ROOT / 'qc_metrics.csv'


def main():
    parser = argparse.ArgumentParser(
        description='Profiling pipeline without batch Procrustes.')
    parser.add_argument('--max-pots', type=int, default=None,
                        help='Cap number of pots (default: all)')
    parser.add_argument('--collection', type=str, default=None,
                        help="Filter by gpp_no prefix, e.g. 'bapd_'")
    parser.add_argument('--shuffle', action='store_true',
                        help='Shuffle pending list (use with --max-pots '
                             'for random sampling across collections)')
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--no-composites', action='store_true',
                        help='Skip composite QC images (faster)')
    args = parser.parse_args()

    for name, path in [('Manifest', MANIFEST_PATH),
                       ('Masks (retrained)', MASKS_DIR_RETRAINED),
                       ('Masks (original)', MASKS_DIR_ORIGINAL),
                       ('Originals', ORIGINALS_DIR)]:
        if not path.exists():
            print(f'WARNING: {name} not found at {path}')


    PROFILES_DIR.mkdir(parents=True, exist_ok=True)
    COMPOSITES_DIR.mkdir(parents=True, exist_ok=True)

    print(f'Manifest:    {MANIFEST_PATH}')
    print(f'Masks:       {MASKS_DIR_RETRAINED} (+ fallbacks)')
    print(f'Originals:   {ORIGINALS_DIR}')
    print(f'Profiles →   {PROFILES_DIR}')
    print(f'Composites → {COMPOSITES_DIR}')
    print(f'QC metrics → {QC_METRICS_PATH}')
    if args.collection:
        print(f'Collection:  {args.collection}')
    print()

    print('Reading manifest...')
    pending = []
    already_done = set()
    with open(MANIFEST_PATH, newline='') as f:
        reader = csv.DictReader(f)
        for row in reader:
            gpp_no = row.get('gpp_no', '')
            if not gpp_no:
                continue
            if str(row.get('profile_present', '')) == '1':
                already_done.add(gpp_no)
            elif row.get('mask_status', '') == 'keep':
                pending.append(gpp_no)

    if args.collection:
        pending = [p for p in pending if p.startswith(args.collection)]

    if args.shuffle:
        import random
        random.seed(args.seed)
        random.shuffle(pending)

    if args.max_pots:
        pending = pending[:args.max_pots]

    prefix_counts = Counter(p.split('_')[0] + '_' for p in pending)
    print(f'Pending:          {len(pending)}')
    print(f'Already profiled: {len(already_done)}')
    print(f'By collection:    {dict(prefix_counts)}')
    print()

    if not pending:
        print('Nothing to do.')
        return

    n_saved = 0
    n_composites = 0
    failures = []
    t0 = time.time()

    qc_existed = QC_METRICS_PATH.exists()
    qc_file = open(QC_METRICS_PATH, 'a', newline='')
    qc_writer = csv.DictWriter(qc_file, fieldnames=QC_FIELDS)
    if not qc_existed:
        qc_writer.writeheader()
        qc_file.flush()

    try:
        for i, gpp_no in enumerate(pending, 1):
            print(f'[{i}/{len(pending)}] {gpp_no}', end=' ', flush=True)

            mask_path = MASKS_DIR_LOCAL / f'{gpp_no}.png'
            if not mask_path.exists():
                mask_path = MASKS_DIR_RETRAINED / f'{gpp_no}.png'
            if not mask_path.exists():
                mask_path = MASKS_DIR_ORIGINAL / f'{gpp_no}.png'
            if not mask_path.exists():
                mask_path = MASKS_DIR_ONEDRIVE / f'{gpp_no}.png'
            if not mask_path.exists():
                print('SKIP (no mask)')
                failures.append({'gpp_no': gpp_no, 'reason': 'no_mask'})
                continue

            orig_path = ORIGINALS_DIR / f'{gpp_no}.jpg'
            if not orig_path.exists():
                print('SKIP (no original)')
                failures.append({'gpp_no': gpp_no, 'reason': 'no_original'})
                continue

            try:
                mask_img = np.array(Image.open(mask_path).convert('L'))
                mask_binary = (mask_img < 128).astype(np.uint8)
                raw_x, raw_y = pf.contour_from_mask(
                    str(mask_path), n_points=750)
                if raw_x is None:
                    print('SKIP (no contour)')
                    failures.append(
                        {'gpp_no': gpp_no, 'reason': 'contour_failed'})
                    continue
            except Exception as e:
                print(f'SKIP (contour: {e})')
                failures.append(
                    {'gpp_no': gpp_no, 'reason': f'contour_error: {e}'})
                continue

            try:
                sym_x, sym_y = pf.symmetrize_profile(raw_x, raw_y)
                if sym_x is None:
                    print('SKIP (symmetrize failed)')
                    failures.append(
                        {'gpp_no': gpp_no, 'reason': 'symmetrize_failed'})
                    continue
            except Exception as e:
                print(f'SKIP (symmetrize: {e})')
                failures.append(
                    {'gpp_no': gpp_no, 'reason': f'symmetrize_error: {e}'})
                continue

            # No batch Procrustes — symmetrize output is the final profile.
            final_x, final_y = sym_x, sym_y

            # Base diagnostic for the printed log
            try:
                _, slope_deg, _, n_base = pf.base_diagnostic(final_x, final_y)
                slope_str = (f'slope={slope_deg:+.2f}° n={n_base}'
                             if np.isfinite(slope_deg) else 'slope=n/a')
            except Exception:
                slope_deg = float('nan')
                slope_str = 'slope=err'

            # QC metrics (raw values, no thresholds — calibrated post-hoc)
            try:
                qc_row = {
                    'gpp_no': gpp_no,
                    'mask_lr_asymmetry':
                        f'{pf.mask_lr_asymmetry(mask_binary):.6f}',
                    'curvature_integral':
                        f'{pf.curvature_integral(final_x, final_y):.6f}',
                    'n_width_extrema':
                        pf.n_width_extrema(final_x, final_y),
                    'convex_hull_ratio':
                        f'{pf.convex_hull_ratio(final_x, final_y):.6f}',
                    'base_slope_deg':
                        (f'{slope_deg:.4f}'
                         if np.isfinite(slope_deg) else ''),
                    'mouth_offset':
                        f'{pf.mouth_offset(final_x, final_y):.6f}',
                }
                qc_writer.writerow(qc_row)
                qc_file.flush()
            except Exception as e:
                print(f'qc failed ({e})  ', end='')

            csv_path = PROFILES_DIR / f'{gpp_no}_symmetrizedprofile.csv'
            try:
                pf.save_profile_csv(gpp_no, final_x, final_y, str(csv_path))
                n_saved += 1
            except Exception as e:
                print(f'CSV save failed ({e})')
                failures.append(
                    {'gpp_no': gpp_no, 'reason': f'csv_save: {e}'})
                continue

            if not args.no_composites:
                composite_path = COMPOSITES_DIR / f'{gpp_no}.jpg'
                try:
                    pf.render_composite(
                        orig_path=str(orig_path),
                        raw_x=raw_x, raw_y=raw_y,
                        final_x=final_x, final_y=final_y,
                        output_path=str(composite_path),
                        gpp_no=gpp_no,
                        show_base_diagnostic=True,
                    )
                    n_composites += 1
                except Exception as e:
                    print(f'composite failed ({e})  ', end='')

            elapsed = time.time() - t0
            rate = i / elapsed if elapsed > 0 else 0
            eta_h = (len(pending) - i) / rate / 3600 if rate > 0 else 0
            print(f'OK {slope_str}  ({rate:.2f}/s ETA {eta_h:.1f}h)')

            if i % 100 == 0:
                gc.collect()
    finally:
        qc_file.close()

    print()
    print(f'=== Done in {(time.time()-t0)/60:.1f} min ===')
    print(f'Saved: {n_saved} profiles, {n_composites} composites')

    if failures:
        print(f'\n{len(failures)} failures:')
        for f in failures[:20]:
            print(f'  {f["gpp_no"]}: {f["reason"]}')
        if len(failures) > 20:
            print(f'  ... and {len(failures) - 20} more')


if __name__ == '__main__':
    main()
