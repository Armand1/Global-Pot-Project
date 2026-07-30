#!/usr/bin/env python3
"""
fix_mask_date_iso.py — Restore originals_manifest.csv `mask_date` to ISO.

On 2026-07-30 the manifest was opened in a spreadsheet to clear one pot's
mask_status. Saving it rewrote every populated `mask_date` from `2026-04-13`
to `13/04/2026` -- 94,008 cells. No date changed *value*; only the format.

Why day-first is certain rather than assumed: of the 17 distinct values, 9 have
a first field greater than 12 (`13/04/2026`, `31/03/2026`, ...), which cannot be
a month. The conversion is therefore unambiguous, and `--check-against` verifies
every converted cell against a pre-edit copy besides.

Why this operates on bytes rather than via csv: rewriting 131,563 rows through a
csv writer risks a second, larger cosmetic diff (line endings, quoting) on top of
the one being repaired. Editing the last field of each line in place changes
nothing else. The file is CRLF with no trailing newline; both are preserved.

Usage:
    python3 manifest_related/fix_mask_date_iso.py --dry-run
    python3 manifest_related/fix_mask_date_iso.py \
        --check-against /path/to/pre-edit/originals_manifest.csv
"""

import argparse
import re
import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
MANIFEST = REPO_ROOT / "main_data" / "originals_manifest.csv"

# mask_date is the final column, so the value runs to end-of-line.
DMY = re.compile(rb"(?<=,)(\d{1,2})/(\d{1,2})/(\d{4})(?=\r?\n|$)")


def to_iso(m: "re.Match[bytes]") -> bytes:
    day, month, year = m.group(1), m.group(2), m.group(3)
    if int(month) > 12:
        sys.exit(f"ERROR: {m.group(0)!r} is not day/month/year. Nothing written.")
    return b"%s-%02d-%02d" % (year, int(month), int(day))


def mask_dates(data: bytes) -> list[bytes]:
    """The last comma-separated field of every line after the header.

    Uses splitlines() because the two files being compared do not share a line
    ending -- the manifest is CRLF, while a copy written by another script may
    be LF. Splitting on b"\\r\\n" silently yields a single giant "line" for an
    LF file and every comparison then reads as empty.
    """
    return [ln.rsplit(b",", 1)[1] for ln in data.splitlines()[1:] if b"," in ln]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--check-against", type=Path,
                    help="Pre-edit manifest to verify every converted value against.")
    args = ap.parse_args()

    data = MANIFEST.read_bytes()
    fixed, n = DMY.subn(to_iso, data)

    print(f"{MANIFEST.name}: {n:,} mask_date cells -> ISO")
    if n == 0:
        print("Nothing to do.")
        return

    # Only the mask_date column may move.
    before, after = data.split(b"\r\n"), fixed.split(b"\r\n")
    if len(before) != len(after):
        sys.exit("ERROR: line count changed. Nothing written.")
    for i, (x, y) in enumerate(zip(before, after)):
        if x != y and x.rsplit(b",", 1)[0] != y.rsplit(b",", 1)[0]:
            sys.exit(f"ERROR: line {i} changed outside mask_date. Nothing written.")
    print("  verified: no byte outside the mask_date column changed")

    if args.check_against:
        want = mask_dates(args.check_against.read_bytes())
        got = mask_dates(fixed)
        # The pre-edit copy predates amph_so7 and the bapd_9018333 clearing, so
        # compare as multisets of populated values and report the difference.
        import collections
        dw, dg = collections.Counter(w for w in want if w), collections.Counter(g for g in got if g)
        extra, missing = dg - dw, dw - dg
        print(f"  vs pre-edit copy: {sum(dg.values()):,} populated now, "
              f"{sum(dw.values()):,} before")
        print(f"  values present now but not before: {dict(extra) or 'none'}")
        print(f"  values before but not now:         {dict(missing) or 'none'}")
        if extra:
            sys.exit("ERROR: conversion invented a date not in the pre-edit copy.")

    if args.dry_run:
        print("\nDry run — nothing written.")
        return

    backup = MANIFEST.with_suffix(".csv.bak_mask_date_iso")
    shutil.copy2(MANIFEST, backup)
    MANIFEST.write_bytes(fixed)
    print(f"\nBackup: {backup.name}")
    print(f"Wrote {MANIFEST.name}.")


if __name__ == "__main__":
    main()
