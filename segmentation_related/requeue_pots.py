#!/usr/bin/env python3
"""
requeue_pots.py — return pots to the segmentation / mask-review pipeline.

WHY THIS EXISTS
---------------
`mask_status` lives in two places, and the JSON is the durable one:

  main_data/originals_manifest.csv          <- documented authority
  <seg_output>/mask_review_retrained.json   <- append-only, actually authoritative

`review_masks_SAM_retrained.py` skips any pot that has a JSON entry
(`load_batch()`: `p['gpp_no'] not in DECISIONS`), and `approve_to_manifest()`
replays EVERY JSON entry back over the manifest with today's date. So clearing
`mask_status` in the manifest by hand is a no-op: it does not reopen review, and
it is reverted at the next sync.

On 2026-07-31 commit fc3539b cleared 230 pots in the manifest to requeue them.
The JSON was not touched. On 2026-08-09 they were re-segmented, the sync replayed
the stale `keep`, and 197 were profiled from masks nobody had re-reviewed — 122 of
which then failed profile review. This script is the operation that was missing.

WHAT A REQUEUE IS
-----------------
Three things must change together or the pot does not actually come back:

  1. manifest  : mask_status='' and mask_date=''   ("blank+blank" = needs work;
                 see fc3539b — a date, any date, hides the pot from review)
  2. JSON      : entry DELETED                     (or review will never offer it)
  3. mask file : deleted, only with --resegment    (the mask FILE is what
                 segmentation_2.0.ipynb checks to decide what to segment)

Use --resegment when the mask itself is wrong. Omit it to reopen review on the
existing mask.

Nothing is written without --apply. Backups are taken of both the manifest and
the JSON before any change, and both are verified afterwards.

USAGE
-----
    # dry run (default) — prints exactly what would change
    python3 requeue_pots.py --ids-file rejects.csv --reason "profile QC 2026-08-09"

    # apply, and delete the masks so segmentation redoes them
    python3 requeue_pots.py --ids-file rejects.csv --reason "..." \
        --resegment --drop-profile --apply

--ids-file accepts any CSV with a `gpp_no` column (a `sample` column, if present,
is ignored — every listed id is requeued).
"""

import argparse
import csv
import datetime
import io
import json
import shutil
import sys
from pathlib import Path

HOME = Path.home()
REPO_ROOT = HOME / 'Documents/Global-Pot-Project'
MANIFEST_PATH = REPO_ROOT / 'main_data/originals_manifest.csv'
GDRIVE_SEG = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
              / 'My Drive/GPP profiling staging/segmentation_output')
GDRIVE_ROOT = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
               / 'My Drive/GPP profiling staging')
DECISIONS_PATH = GDRIVE_SEG / 'mask_review_retrained.json'
MASK_DIRS = [GDRIVE_SEG / 'masks_retrained', GDRIVE_SEG / 'masks']
OVERLAY_DIRS = [GDRIVE_SEG / 'mask_overlays_retrained', GDRIVE_SEG / 'mask_overlays']
PROFILES_DIR = GDRIVE_ROOT / 'profiles_oriented'
COMPOSITES_DIR = GDRIVE_ROOT / 'profile_composites_oriented'
LOG_PATH = REPO_ROOT / 'logs/requeue_log.csv'


def read_ids(path: Path) -> list:
    with open(path, newline='') as f:
        rows = list(csv.DictReader(f))
    if not rows or 'gpp_no' not in rows[0]:
        sys.exit(f'ERROR: {path} has no gpp_no column')
    seen, out = set(), []
    for r in rows:
        g = (r.get('gpp_no') or '').strip()
        if g and g not in seen:
            seen.add(g)
            out.append(g)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument('--ids-file', type=Path, help='CSV with a gpp_no column')
    src.add_argument('--ids', type=str,
                     help='comma-separated gpp_nos. NOTE: some gpp_nos contain '
                          'commas (e.g. bm_1862,0712.2) and CANNOT be passed '
                          'this way -- use --ids-file for those')
    ap.add_argument('--allow-missing', action='store_true',
                    help='proceed even if some ids are absent from the manifest')
    ap.add_argument('--reason', required=True,
                    help='why these are being requeued (recorded in the log)')
    ap.add_argument('--resegment', action='store_true',
                    help='delete mask + overlay files so segmentation redoes them')
    ap.add_argument('--drop-profile', action='store_true',
                    help='delete profile CSV + composite (use if already profiled)')
    ap.add_argument('--apply', action='store_true',
                    help='actually write; without it this is a dry run')
    args = ap.parse_args()

    ids = read_ids(args.ids_file) if args.ids_file else \
        [s.strip() for s in args.ids.split(',') if s.strip()]
    idset = set(ids)
    print(f'{len(ids)} pots requested\n')

    # ── manifest ────────────────────────────────────────────────────────────
    with open(MANIFEST_PATH, newline='') as f:
        reader = csv.DictReader(f)
        fieldnames = list(reader.fieldnames)
        rows = list(reader)

    found, man_changes = set(), []
    for row in rows:
        g = row.get('gpp_no', '')
        if g in idset:
            found.add(g)
            if row.get('mask_status', '') or row.get('mask_date', ''):
                man_changes.append((g, row.get('mask_status', ''),
                                    row.get('mask_date', '')))
    missing = idset - found
    print(f'manifest : {len(man_changes)} rows would be set to blank/blank')
    if missing:
        # A silent partial requeue is worse than no requeue: it leaves some pots
        # believed-requeued but still carrying a stale JSON verdict. Commonly a
        # gpp_no containing a comma passed via --ids (bm_1862,0712.2).
        print(f'           ERROR: {len(missing)} ids not in manifest: '
              f'{sorted(missing)[:5]}')
        if not args.allow_missing:
            sys.exit('Aborting. Use --ids-file for gpp_nos containing commas, '
                     'or --allow-missing to proceed anyway.')

    # ── JSON ────────────────────────────────────────────────────────────────
    decisions = json.load(open(DECISIONS_PATH))
    json_hits = {g: decisions[g] for g in ids if g in decisions}
    print(f'JSON     : {len(json_hits)} of {len(decisions)} entries would be deleted')
    if json_hits:
        kinds = {}
        for v in json_hits.values():
            kinds[v] = kinds.get(v, 0) + 1
        print(f'           verdicts being removed: {kinds}')

    # ── files ───────────────────────────────────────────────────────────────
    def existing(dirs, ext):
        return [d / f'{g}{ext}' for g in ids for d in dirs if (d / f'{g}{ext}').exists()]

    masks = existing(MASK_DIRS, '.png') if args.resegment else []
    overlays = existing(OVERLAY_DIRS, '.jpg') if args.resegment else []
    # Profiles are named <gpp_no>_symmetrizedprofile.csv, NOT <gpp_no>.csv.
    profiles = existing([PROFILES_DIR], '_symmetrizedprofile.csv') \
        if args.drop_profile else []
    composites = existing([COMPOSITES_DIR], '.jpg') if args.drop_profile else []
    if args.resegment:
        print(f'files    : {len(masks)} masks + {len(overlays)} overlays would be DELETED')
    else:
        print('files    : masks kept (no --resegment) — review reopens on the existing mask')
    if args.drop_profile:
        print(f'           {len(profiles)} profile CSVs + {len(composites)} composites '
              f'would be DELETED')

    if not args.apply:
        print('\nDRY RUN — nothing written. Re-run with --apply to commit.')
        return

    # ── apply ───────────────────────────────────────────────────────────────
    stamp = datetime.datetime.now().strftime('%Y%m%d_%H%M%S')
    man_bak = MANIFEST_PATH.with_name(f'originals_manifest.bak_requeue_{stamp}.csv')
    json_bak = DECISIONS_PATH.with_name(f'mask_review_retrained.bak_requeue_{stamp}.json')
    shutil.copy(MANIFEST_PATH, man_bak)
    shutil.copy(DECISIONS_PATH, json_bak)
    print(f'\nbackups: {man_bak.name}, {json_bak.name}')

    for row in rows:
        if row.get('gpp_no', '') in idset:
            row['mask_status'] = ''
            row['mask_date'] = ''
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=fieldnames)
    w.writeheader()
    w.writerows(rows)
    MANIFEST_PATH.write_text(buf.getvalue())

    for g in json_hits:
        del decisions[g]
    DECISIONS_PATH.write_text(json.dumps(decisions, indent=2))

    deleted = 0
    for p in masks + overlays + profiles + composites:
        p.unlink()
        deleted += 1

    # ── verify ──────────────────────────────────────────────────────────────
    chk = {r['gpp_no']: (r['mask_status'], r['mask_date'])
           for r in csv.DictReader(open(MANIFEST_PATH, newline=''))
           if r['gpp_no'] in idset}
    bad = {g: v for g, v in chk.items() if v != ('', '')}
    again = json.load(open(DECISIONS_PATH))
    still = [g for g in ids if g in again]
    print(f'\napplied: {len(man_changes)} manifest rows blanked, '
          f'{len(json_hits)} JSON entries removed, {deleted} files deleted')
    if bad:
        sys.exit(f'VERIFY FAILED: {len(bad)} manifest rows not blank: {list(bad)[:5]}')
    if still:
        sys.exit(f'VERIFY FAILED: {len(still)} JSON entries survive: {still[:5]}')
    print('verified: manifest blank/blank and JSON clear for all requested ids')

    LOG_PATH.parent.mkdir(exist_ok=True)
    new = not LOG_PATH.exists()
    with open(LOG_PATH, 'a', newline='') as f:
        lw = csv.writer(f)
        if new:
            lw.writerow(['date', 'n_pots', 'resegment', 'drop_profile',
                         'reason', 'manifest_backup', 'json_backup'])
        lw.writerow([datetime.date.today().isoformat(), len(ids), args.resegment,
                     args.drop_profile, args.reason, man_bak.name, json_bak.name])
    print(f'logged to {LOG_PATH}')

    print('\nNOTE: the manifest has changed locally. Push it to Drive so Colab '
          'reads the same state:\n'
          '    rclone copyto "%s" gdrive:"GPP segmentation/originals_manifest.csv"'
          % MANIFEST_PATH)


if __name__ == '__main__':
    main()
