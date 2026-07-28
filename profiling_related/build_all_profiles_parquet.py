#!/usr/bin/env python3
"""Build the canonical consolidated profile parquet from per-pot profile CSVs.

WHAT THIS DOES
--------------
Full rebuild from source, every time. It reads every per-pot
`<gpp_no>_symmetrizedprofile.csv` on Google Drive and writes a single dated
parquet. It is not an incremental append: the output is a pure function of the
CSVs on disk plus the manifest, so it can always be regenerated. That is what
allows the parquet to be treated as a disposable derivative (ARCHITECTURE.md
Principle 4) and kept out of git.

To add newly profiled pots: drop their CSVs in `profiles_oriented/`, set
`profile_present=1` in the manifest, and rerun. No append logic required.

SOURCES (in precedence order — first wins if a pot appears twice)
    profiles_oriented/   newer oriented pipeline
    profiles_clean/      older pipeline (includes migrated legacy profiles)

QC AUTHORITY
------------
The manifest is the single source of truth. A pot is included **iff**
`profile_present == 1` in `main_data/originals_manifest.csv`. There is no
separate bad-profile list to fall out of sync or go missing — every QC decision,
past and future, is expressed through that one flag.

This mechanically enforces the consistency rule: the parquet contains exactly the
flagged set. The build FAILS rather than writing a drifted file.

OUTPUT — two copies, written in a deliberate order
--------------------------------------------------
`all_profiles_<DDMMYY>.parquet` is written to BOTH:

    main_data/                 local mirror (gitignored) - written and verified FIRST
    GPP profiling staging/     GDrive, authoritative - copied to SECOND, md5-checked

Why this order: large-file I/O on the Drive FUSE mount is demonstrably unreliable.
On 2026-07-28 `all_profiles_120526.parquet` could not be parsed from the mount at
all (`Couldn't deserialize thrift`) until copied locally — the file was there but
only partly materialised. Writing 378 MB straight to the mount can therefore
produce a silently truncated canonical store. So the build writes to fast local
disk, re-opens the file to prove it parses, and only then copies to Drive and
compares md5 on both sides.

GDrive is authoritative because Colab reads it and it is off-machine; the local
copy is a verified mirror, and the printed md5 makes drift detectable rather than
assumed. Never overwrites: if either target exists the build aborts. Supersede by
building a new date and moving the old file to `paraqets_old/`.

PERFORMANCE
-----------
Google Drive FUSE reads roughly one file per second per thread, so reading ~107k
CSVs directly from the mount takes hours. `--stage` bulk-copies the needed CSVs to
local disk first and reads from there, which is what `deeplab_retrain.ipynb` does
for the same reason. Staging is incremental: files already present with the right
size are not re-copied, so repeat builds are fast. Budget ~1-2 GB of local space.

Usage:
    python3 build_all_profiles_parquet.py --stage        # RECOMMENDED
    python3 build_all_profiles_parquet.py                # read straight from Drive (slow)
    python3 build_all_profiles_parquet.py --stage --dry-run   # report, write nothing
    python3 build_all_profiles_parquet.py --date 280726  # force a date stamp
"""

import argparse
import csv
import hashlib
import os
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HOME = Path.home()
GDRIVE_ROOT = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
               / 'My Drive/GPP profiling staging')
REPO_ROOT = Path(__file__).resolve().parent.parent

# Precedence order: a pot found in an earlier directory is not re-read from a later one.
SOURCE_DIRS = [
    ('oriented', GDRIVE_ROOT / 'profiles_oriented'),
    ('clean',    GDRIVE_ROOT / 'profiles_clean'),
]
MANIFEST_PATH = REPO_ROOT / 'main_data/originals_manifest.csv'
DEFAULT_MIRROR_DIR = REPO_ROOT / 'main_data'        # gitignored via main_data/*.parquet
DEFAULT_STAGE_DIR = Path.home() / '.cache/gpp_profile_staging'
SUFFIX = '_symmetrizedprofile.csv'
EXPECTED_POINTS = 250


def load_flagged(manifest_path):
    """gpp_no set where profile_present == 1. The QC authority."""
    if not manifest_path.exists():
        sys.exit(f'FATAL: manifest not found: {manifest_path}')
    flagged = set()
    with open(manifest_path, newline='') as fh:
        for row in csv.DictReader(fh):
            if row.get('profile_present', '').strip() == '1':
                flagged.add(row['gpp_no'])
    if not flagged:
        sys.exit('FATAL: manifest contains no profile_present==1 rows')
    return flagged


def index_sources():
    """Map gpp_no -> (path, source label), honouring precedence order."""
    index, per_source = {}, {}
    for label, d in SOURCE_DIRS:
        if not d.exists():
            sys.exit(f'FATAL: source directory missing: {d}')
        names = [n for n in os.listdir(d) if n.endswith(SUFFIX)]
        per_source[label] = len(names)
        for n in names:
            gpp_no = n[:-len(SUFFIX)]
            if gpp_no not in index:            # earlier source wins
                index[gpp_no] = (d / n, label)
    return index, per_source


def stage_locally(todo, stage_dir, workers):
    """Bulk-copy the needed CSVs to local disk; return rewritten (gpp_no, path) list.

    Drive FUSE is ~1 file/sec/thread, so reading in place is prohibitively slow.
    Copying is incremental — a file already present at the right size is skipped —
    so repeat builds cost almost nothing. A short copy is retried once, then fails.
    """
    stage_dir.mkdir(parents=True, exist_ok=True)
    print(f'\nStaging {len(todo):,} CSVs to {stage_dir} ...')

    def one(item):
        gpp_no, src = item
        dst = stage_dir / src.name
        try:
            src_size = src.stat().st_size
            if dst.exists() and dst.stat().st_size == src_size:
                return gpp_no, dst, None, True          # cache hit
            for attempt in (1, 2):
                shutil.copyfile(src, dst)
                if dst.stat().st_size == src_size:
                    return gpp_no, dst, None, False
            return gpp_no, None, f'short copy ({dst.stat().st_size} != {src_size})', False
        except Exception as e:                           # noqa: BLE001
            return gpp_no, None, f'{type(e).__name__}: {e}', False

    t0 = time.time()
    done = 0
    out, errors, cached = [], [], 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for gpp_no, dst, err, hit in ex.map(one, todo):
            done += 1
            if err:
                errors.append((gpp_no, err))
            else:
                out.append((gpp_no, dst))
                cached += hit
            if done % 10000 == 0:
                print(f'  {done:,}/{len(todo):,}  {time.time()-t0:.0f}s', flush=True)

    print(f'  staged {len(out):,} ({cached:,} already present) in {time.time()-t0:.0f}s')
    if errors:
        print(f'\nFATAL: {len(errors)} file(s) failed to stage:')
        for g, e in errors[:20]:
            print(f'    {g}: {e}')
        sys.exit('Refusing to build from an incomplete staging directory.')
    return out


def read_profile(args):
    """Return (gpp_no, x, y, point_order) arrays, or (gpp_no, None, err)."""
    gpp_no, path = args
    try:
        with open(path, newline='') as fh:
            rows = list(csv.DictReader(fh))
        if not rows:
            return gpp_no, None, 'empty file'
        x = np.fromiter((float(r['x']) for r in rows), dtype=np.float64, count=len(rows))
        y = np.fromiter((float(r['y']) for r in rows), dtype=np.float64, count=len(rows))
        o = np.fromiter((int(r['point_order']) for r in rows), dtype=np.int64, count=len(rows))
        inner = {r['gpp_no'] for r in rows}
        if inner != {gpp_no}:
            return gpp_no, None, f'gpp_no mismatch inside file: {sorted(inner)[:3]}'
        return gpp_no, (x, y, o), None
    except Exception as e:                      # noqa: BLE001 - report, don't abort the run
        return gpp_no, None, f'{type(e).__name__}: {e}'


def md5sum(path, chunk=1 << 20):
    h = hashlib.md5()
    with open(path, 'rb') as fh:
        for block in iter(lambda: fh.read(chunk), b''):
            h.update(block)
    return h.hexdigest()


def verify_parquet(path, expect_pots, expect_rows):
    """Re-open a written parquet and prove it parses and is complete.

    Guards against silently truncated writes — see the module docstring.
    """
    pf = pq.ParquetFile(path)                       # reads footer
    if pf.metadata.num_rows != expect_rows:
        return f'row count {pf.metadata.num_rows:,} != expected {expect_rows:,}'
    tbl = pq.read_table(path, columns=['gpp_no'])   # forces page decode
    n = tbl.column('gpp_no').to_pandas().nunique()
    if n != expect_pots:
        return f'pot count {n:,} != expected {expect_pots:,}'
    return None


def write_both(table, local_path, gdrive_path, n_pots):
    """Write local first, verify, then copy to Drive and compare checksums."""
    print(f'\nWriting local mirror: {local_path}')
    local_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, local_path, compression='snappy')
    err = verify_parquet(local_path, n_pots, table.num_rows)
    if err:
        sys.exit(f'FATAL: local write failed verification — {err}')
    local_md5 = md5sum(local_path)
    print(f'  verified: {table.num_rows:,} rows, {n_pots:,} pots, '
          f'{local_path.stat().st_size / 1e6:.1f} MB')
    print(f'  md5: {local_md5}')

    if gdrive_path is None:
        print('  --no-gdrive: authoritative copy NOT written.')
        return local_md5

    print(f'\nCopying to Drive: {gdrive_path}')
    gdrive_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(local_path, gdrive_path)
    if gdrive_path.stat().st_size != local_path.stat().st_size:
        sys.exit('FATAL: Drive copy is a different size — partial write. '
                 'The local mirror is good; retry the copy.')
    gdrive_md5 = md5sum(gdrive_path)
    if gdrive_md5 != local_md5:
        sys.exit(f'FATAL: Drive copy md5 {gdrive_md5} != local {local_md5}. '
                 'The local mirror is good; retry the copy.')
    print(f'  md5 matches local: {gdrive_md5}')
    return local_md5


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--date', help='DDMMYY stamp for the output (default: today)')
    ap.add_argument('--out-dir', type=Path, default=GDRIVE_ROOT,
                    help='authoritative output dir on GDrive')
    ap.add_argument('--mirror-dir', type=Path, default=DEFAULT_MIRROR_DIR,
                    help=f'local mirror dir, written and verified first '
                         f'(default: {DEFAULT_MIRROR_DIR}, gitignored)')
    ap.add_argument('--no-gdrive', action='store_true',
                    help='write only the local mirror (for testing)')
    ap.add_argument('--manifest', type=Path, default=MANIFEST_PATH)
    ap.add_argument('--workers', type=int, default=16, help='parallel CSV readers/copiers')
    ap.add_argument('--stage', nargs='?', const=DEFAULT_STAGE_DIR, type=Path, default=None,
                    metavar='DIR',
                    help='bulk-copy CSVs to local disk first, then build from there. '
                         'Strongly recommended: Drive FUSE is ~1 file/sec/thread. '
                         f'Default DIR: {DEFAULT_STAGE_DIR}')
    ap.add_argument('--clean-stage', action='store_true',
                    help='delete the staging directory when the build finishes')
    ap.add_argument('--dry-run', action='store_true', help='report only, write nothing')
    ap.add_argument('--allow-partial', action='store_true',
                    help='write even if some flagged pots have no CSV (NOT recommended)')
    args = ap.parse_args()

    stamp = args.date or date.today().strftime('%d%m%y')
    name = f'all_profiles_{stamp}.parquet'
    gdrive_path = None if args.no_gdrive else args.out_dir / name
    local_path = args.mirror_dir / name
    if not args.dry_run:
        for p in [local_path, gdrive_path]:
            if p is not None and p.exists():
                sys.exit(f'FATAL: {p} already exists. Builds are never overwritten — '
                         f'use --date for a different stamp, or move the old file to '
                         f'paraqets_old/.')

    print(f'Manifest : {args.manifest}')
    flagged = load_flagged(args.manifest)
    print(f'  profile_present==1: {len(flagged):,}')

    print('Indexing source directories ...')
    index, per_source = index_sources()
    for label, n in per_source.items():
        print(f'  {label:9s}: {n:,} CSVs')
    print(f'  unique pots with a CSV: {len(index):,}')

    # ---- reconcile the two sides before doing any work -------------------
    missing = sorted(flagged - index.keys())          # flagged but no CSV
    extra = len(index.keys() - flagged)               # CSV but not flagged (QC rejects)
    print(f'\n  flagged with a CSV   : {len(flagged) - len(missing):,}')
    print(f'  flagged WITHOUT a CSV: {len(missing):,}')
    print(f'  CSVs not flagged (excluded): {extra:,}')

    if missing and not args.allow_partial:
        print('\nFATAL: these pots are flagged profile_present=1 but have no CSV:')
        for g in missing[:20]:
            print(f'    {g}')
        if len(missing) > 20:
            print(f'    ... and {len(missing) - 20} more')
        sys.exit('Refusing to write an incomplete build. Fix the manifest or restore the '
                 'CSVs, or rerun with --allow-partial if this is understood and intended.')

    todo = [(g, index[g][0]) for g in sorted(flagged & index.keys())]

    if args.stage:
        todo = stage_locally(todo, args.stage, args.workers)
    else:
        print('\nNOTE: reading directly from Google Drive. This is slow '
              '(~1 file/sec/thread); consider --stage.')

    t0 = time.time()
    print(f'\nReading {len(todo):,} profile CSVs ...')
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        results = list(ex.map(read_profile, todo))
    print(f'  read in {time.time()-t0:.0f}s')

    errors = [(g, e) for g, payload, e in results if payload is None]
    if errors:
        print(f'\nFATAL: {len(errors)} profile(s) could not be read:')
        for g, e in errors[:20]:
            print(f'    {g}: {e}')
        sys.exit('Refusing to write a build with unreadable inputs.')

    ids = [g for g, _, _ in results]
    counts = np.fromiter((len(p[0]) for _, p, _ in results), dtype=np.int64, count=len(results))
    odd = [(g, int(c)) for (g, _, _), c in zip(results, counts) if c != EXPECTED_POINTS]
    if odd:
        print(f'\nWARNING: {len(odd)} pot(s) do not have {EXPECTED_POINTS} points, e.g. {odd[:5]}')

    table = pa.table({
        'gpp_no': pa.array(np.repeat(np.array(ids, dtype=object), counts), type=pa.string()),
        'x': pa.array(np.concatenate([p[0] for _, p, _ in results])),
        'y': pa.array(np.concatenate([p[1] for _, p, _ in results])),
        'point_order': pa.array(np.concatenate([p[2] for _, p, _ in results])),
    })

    # ---- the consistency rule, enforced ----------------------------------
    built = set(ids)
    if not args.allow_partial and built != flagged:
        sys.exit(f'FATAL: built set != flagged set '
                 f'(built {len(built):,}, flagged {len(flagged):,}). Refusing to write.')

    print(f'\nBuilt: {len(built):,} pots, {table.num_rows:,} rows')
    if args.dry_run:
        print('--dry-run: nothing written.')
    else:
        write_both(table, local_path, gdrive_path, len(built))
        print('\nRemember: move the superseded build to paraqets_old/ and update '
              'ARCHITECTURE.md if this becomes the canonical file.')

    if args.stage and args.clean_stage:
        shutil.rmtree(args.stage, ignore_errors=True)
        print(f'Removed staging directory {args.stage}')
    elif args.stage:
        print(f'Staging directory kept at {args.stage} (reused by the next build; '
              f'pass --clean-stage to remove)')


if __name__ == '__main__':
    main()
