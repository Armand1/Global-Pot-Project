#!/usr/bin/env python3
"""
regenerate_composites.py — Re-render QC composites without re-profiling.

Every composite written before 2026-07-31 has its right-hand panel upside
down: render_composite called ax2.invert_yaxis() on the belief that profile y
increases downward, when in fact it increases from foot (y_min) to mouth
(y_max). That line is gone; this re-renders the affected composites.

Only the picture was wrong. The profile CSVs are correct and consistent with
the 107,309 already in the parquet, so nothing is re-profiled here: the final
outline is read straight from its saved CSV. The raw contour for the left-hand
panel is not stored, so it is re-extracted from the mask -- cheap, and it
exercises no part of the symmetrisation.

KNOWN, DELIBERATELY NOT FIXED: the red line and its "base slope" label still
mark the MOUTH. find_base_segment looks for the base in the largest-y region,
and largest y is the mouth. With the panel now the right way up the red line
appears at the top. That is a separate decision -- correcting it changes the
meaning of base_slope_deg for every future run -- so it is left alone here
rather than smuggled in.

Resumable: each finished pot is appended to a done-file, so an interrupted run
picks up where it stopped. Long jobs on this data get killed.

Usage:
    python3 profiling_related/regenerate_composites.py --list PATH [--limit N]
    nohup python3 profiling_related/regenerate_composites.py --list /tmp/x.txt \
        > /tmp/regen.log 2>&1 &
"""

import argparse
import sys
import time
from pathlib import Path

import numpy as np
from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parent))
import profile_functions as pf

HOME = Path.home()
ONEDRIVE = (HOME / 'Library/CloudStorage/OneDrive-ImperialCollegeLondon'
            / 'Global Pot Project  Master')
GDRIVE = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
          / 'My Drive/GPP profiling staging')
ORIGINALS = ONEDRIVE / 'images/originals'
PROFILES = GDRIVE / 'profiles_oriented'
COMPOSITES = GDRIVE / 'profile_composites_oriented'
MASK_DIRS = [GDRIVE / 'segmentation_output/masks_retrained',
             GDRIVE / 'segmentation_output/masks',
             ONEDRIVE / 'images/derived/segmented']


def find_mask(gpp_no: str):
    for d in MASK_DIRS:
        p = d / f'{gpp_no}.png'
        if p.exists():
            return p
    return None


def load_profile(gpp_no: str):
    import csv
    p = PROFILES / f'{gpp_no}_symmetrizedprofile.csv'
    if not p.exists():
        return None, None
    with open(p, newline='') as f:
        rows = list(csv.DictReader(f))
    return (np.array([float(r['x']) for r in rows]),
            np.array([float(r['y']) for r in rows]))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument('--list', type=Path, required=True,
                    help='File of gpp_nos, one per line.')
    ap.add_argument('--done-file', type=Path,
                    default=Path('/tmp/regen_composites_done.txt'))
    ap.add_argument('--limit', type=int, default=None)
    args = ap.parse_args()

    wanted = [l.strip() for l in args.list.read_text().splitlines() if l.strip()]
    done = set()
    if args.done_file.exists():
        done = {l.strip() for l in args.done_file.read_text().splitlines() if l.strip()}
    todo = [g for g in wanted if g not in done]
    if args.limit:
        todo = todo[:args.limit]

    print(f'Listed        : {len(wanted):,}')
    print(f'Already done  : {len(done):,}')
    print(f'To render     : {len(todo):,}')
    print(f'Composites -> {COMPOSITES}\n', flush=True)

    ok = failed = 0
    t0 = time.time()
    with open(args.done_file, 'a') as donef:
        for i, g in enumerate(todo, 1):
            print(f'[{i}/{len(todo)}] {g}', end=' ', flush=True)
            try:
                fx, fy = load_profile(g)
                if fx is None:
                    print('SKIP (no profile csv)'); failed += 1; continue
                mask_path = find_mask(g)
                if mask_path is None:
                    print('SKIP (no mask)'); failed += 1; continue
                orig = ORIGINALS / f'{g}.jpg'
                if not orig.exists():
                    print('SKIP (no original)'); failed += 1; continue

                rx, ry = pf.contour_from_mask(str(mask_path), n_points=750)
                if rx is None:
                    print('SKIP (no contour)'); failed += 1; continue

                pf.render_composite(
                    orig_path=str(orig), raw_x=rx, raw_y=ry,
                    final_x=fx, final_y=fy,
                    output_path=str(COMPOSITES / f'{g}.jpg'),
                    gpp_no=g, show_base_diagnostic=True)
                donef.write(g + '\n'); donef.flush()
                ok += 1
                rate = i / (time.time() - t0)
                print(f'OK  ({rate:.2f}/s ETA {(len(todo)-i)/rate/3600:.1f}h)')
            except Exception as e:
                print(f'SKIP ({type(e).__name__}: {e})')
                failed += 1

    print(f'\n=== rendered {ok:,}, skipped {failed:,}, '
          f'{(time.time()-t0)/3600:.1f}h ===')


if __name__ == '__main__':
    main()
