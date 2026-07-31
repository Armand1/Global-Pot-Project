#!/usr/bin/env python3
"""
flag_profiled.py — Set profile_present=1 for pots that really do have a profile.

Nothing in the pipeline does this automatically. run_profiling_oriented.py only
*reads* profile_present (to skip work already done) and build_all_profiles_parquet.py
reads it as the QC authority for what belongs in the store. Flagging is a
deliberate step, and it does two jobs at once:

  1. the bookkeeping the consistency rule requires -- the canonical parquet must
     contain exactly the profile_present=1 set, no more and no fewer; and
  2. the resume mechanism -- once flagged, a profiling rerun skips these pots and
     works only on what is left. The profiler does NOT check whether an output
     CSV already exists, so without this step a rerun redoes everything.

A pot is flagged only if its CSV is opened and found to hold the expected number
of points. Existence is not enough and the run log is not evidence: the parquet
build hard-fails if any flagged pot has no readable CSV, so a wrong flag here
breaks the build rather than quietly degrading it.

Slow by nature -- each check is a separate read across the Drive FUSE mount, so
budget on the order of a second per pot. Progress is printed as it goes.

Usage:
    python3 profiling_related/flag_profiled.py                # dry run
    python3 profiling_related/flag_profiled.py --apply
    python3 profiling_related/flag_profiled.py --only amph_so7 --apply
"""

import argparse
import csv
import shutil
import sys
from pathlib import Path

HOME = Path.home()
REPO_ROOT = Path(__file__).resolve().parent.parent
MANIFEST = REPO_ROOT / "main_data" / "originals_manifest.csv"
PROFILES_DIR = (HOME / "Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com"
                / "My Drive/GPP profiling staging/profiles_oriented")

EXPECTED_POINTS = 250


def profile_ok(gpp_no: str) -> tuple[bool, str]:
    """Is there a readable profile CSV of the right shape for this pot?"""
    path = PROFILES_DIR / f"{gpp_no}_symmetrizedprofile.csv"
    if not path.exists():
        return False, "no csv"
    try:
        with open(path, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
    except Exception as e:
        return False, f"unreadable: {e}"
    if len(rows) != EXPECTED_POINTS:
        return False, f"{len(rows)} points, expected {EXPECTED_POINTS}"
    # A profile of NaNs would parse and count correctly, so check the values.
    try:
        for r in rows[:5] + rows[-5:]:
            float(r["x"]); float(r["y"])
    except (KeyError, ValueError, TypeError) as e:
        return False, f"bad coordinates: {e}"
    return True, "ok"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true",
                    help="Write the manifest. Without this, report only.")
    ap.add_argument("--only", nargs="*", metavar="GPP_NO",
                    help="Restrict to these pots (e.g. a single pot to unblock).")
    ap.add_argument("--only-file", type=Path, metavar="PATH",
                    help="Restrict to the gpp_nos listed one per line in PATH. "
                         "Use this when a CSV existing on disk is not by itself "
                         "sufficient evidence -- e.g. profiles left by an older "
                         "run whose mask has since been hand-edited, which would "
                         "flag a contour that no longer matches its mask.")
    args = ap.parse_args()

    if args.only_file:
        listed = [l.strip() for l in args.only_file.read_text().splitlines()
                  if l.strip()]
        args.only = (args.only or []) + listed
        print(f"Restricting to {len(listed):,} pots from {args.only_file.name}")

    with open(MANIFEST, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fieldnames = list(reader.fieldnames)
        rows = list(reader)

    before = sum(1 for r in rows if r["profile_present"] == "1")

    candidates = [r for r in rows
                  if r["profile_present"] == "0" and r["mask_status"] == "keep"]
    if args.only:
        wanted = set(args.only)
        candidates = [r for r in candidates if r["gpp_no"] in wanted]
        missing = wanted - {r["gpp_no"] for r in candidates}
        if missing:
            print(f"NOTE: not eligible (not keep/unprofiled): {sorted(missing)}")

    print(f"Manifest profile_present=1 : {before:,}")
    print(f"Candidates (keep, unprofiled): {len(candidates):,}")
    print(f"Checking CSVs in {PROFILES_DIR.name}/ ...\n")

    flagged, reasons = [], {}
    for i, row in enumerate(candidates, 1):
        ok, why = profile_ok(row["gpp_no"])
        if ok:
            flagged.append(row)
        else:
            reasons[row["gpp_no"]] = why
        if i % 100 == 0 or i == len(candidates):
            print(f"  {i:,}/{len(candidates):,} checked, "
                  f"{len(flagged):,} with a valid profile", flush=True)

    print(f"\nTo flag profile_present 0 -> 1 : {len(flagged):,}")
    print(f"No usable profile (left at 0)  : {len(reasons):,}")
    if reasons:
        from collections import Counter
        for why, n in Counter(reasons.values()).most_common(5):
            print(f"    {n:>6,}  {why}")
        sample = [g for g, w in reasons.items() if w == "no csv"][:6]
        if sample:
            print(f"    e.g. {sample}")

    print(f"\nprofile_present=1 would become : {before + len(flagged):,}")

    if not args.apply:
        print("\nDry run -- nothing written. Re-run with --apply.")
        return
    if not flagged:
        print("\nNothing to flag.")
        return

    backup = MANIFEST.with_suffix(".csv.bak_flag_profiled")
    shutil.copy2(MANIFEST, backup)

    for row in flagged:
        row["profile_present"] = "1"

    with open(MANIFEST, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

    after = sum(1 for r in rows if r["profile_present"] == "1")
    print(f"\nBackup: {backup.name}")
    print(f"Wrote manifest. profile_present=1 : {before:,} -> {after:,}")
    print("\nNext: rerun run_profiling_oriented.py -- it will now skip these "
          "and process only the remainder.")


if __name__ == "__main__":
    main()
