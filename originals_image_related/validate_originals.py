#!/usr/bin/env python3
"""
validate_originals.py — Check integrity of the Global Pot Project image archive.

Compares three sources of truth:
  1. main_data/master_metadata.csv     — registered pots (descriptive metadata)
  2. main_data/originals_manifest.csv  — recorded state of the OneDrive originals
  3. OneDrive images/originals/        — the actual files on disk

Reports:
  A. Files on OneDrive but not in the manifest (unregistered)
  B. Files in the manifest but missing from OneDrive (lost)
  C. Files whose MD5 differs from the manifest (altered since recorded)
  D. Files that DO NOT DECODE as images (corrupt at source)
  E. Manifest <-> master_metadata reconciliation

WHY CHECK D EXISTS
------------------
Checksum agreement is not image validity. On 2026-07-28 an audit found 29
originals that could not be opened at all — 28 British Museum files whose
contents are high-entropy noise with no JPEG marker anywhere, and one
zero-byte file whose manifest md5 was the md5 of the empty string. **Every
one had an md5 matching the manifest**, because the corruption predated
manifest generation. A checksum-only validator certifies them as healthy.
Those files sat undetected until segmentation choked on them.

So this tool decodes as well as hashes. Both are done in a single read.

Usage:
    python3 validate_originals.py                # full check (hash + decode)
    python3 validate_originals.py --no-md5       # skip checksums
    python3 validate_originals.py --no-decode    # skip image decoding
    python3 validate_originals.py --quick        # skip both (structure only, fast)
    python3 validate_originals.py --report-csv out.csv   # per-file results
"""

import argparse
import csv
import hashlib
import io
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from PIL import Image

Image.MAX_IMAGE_PIXELS = None          # these are museum scans, not decompression bombs

# ── Paths ─────────────────────────────────────────────────────────────────────

REPO_ROOT = Path(__file__).resolve().parent.parent
ONEDRIVE_ROOT = Path.home() / "Library/CloudStorage/OneDrive-ImperialCollegeLondon"
ONEDRIVE_GPP = ONEDRIVE_ROOT / "Global Pot Project  Master"
ORIGINALS_DIR = ONEDRIVE_GPP / "images" / "originals"
METADATA_CSV = REPO_ROOT / "main_data" / "master_metadata.csv"
MANIFEST_CSV = REPO_ROOT / "main_data" / "originals_manifest.csv"

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".tif", ".tiff"}


# ── Utilities ─────────────────────────────────────────────────────────────────

def load_csv(path: Path) -> list:
    if not path.exists():
        sys.exit(f"FATAL: expected file not found: {path}\n"
                 f"       (paths moved to main_data/ in the 2026-07-28 reorganisation)")
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def inspect(args):
    """One read per file -> md5 and decode status.

    Returns (name, md5_or_None, decode_error_or_None).
    """
    name, path, want_md5, want_decode = args
    try:
        blob = path.read_bytes()
    except Exception as e:                                     # noqa: BLE001
        return name, None, f"unreadable: {type(e).__name__}"

    digest = hashlib.md5(blob).hexdigest() if want_md5 else None

    err = None
    if want_decode:
        try:
            with Image.open(io.BytesIO(blob)) as im:
                im.verify()                  # structural check
            with Image.open(io.BytesIO(blob)) as im:
                im.load()                    # forces full pixel decode; catches truncation
        except Exception as e:                                 # noqa: BLE001
            err = type(e).__name__
    return name, digest, err


# ── Checks ────────────────────────────────────────────────────────────────────

def check_files(verify_md5: bool, verify_decode: bool, workers: int):
    """Compare live OneDrive files against the manifest."""
    manifest_rows = load_csv(MANIFEST_CSV)
    # Rows with a blank filename are known metadata-only records (e.g. the lost
    # African collection); they have no file and are not drift.
    manifest = {r["filename"]: r for r in manifest_rows if r.get("filename")}
    fileless = sum(1 for r in manifest_rows if not r.get("filename"))

    on_disk = {}
    if ORIGINALS_DIR.exists():
        on_disk = {f.name: f for f in ORIGINALS_DIR.iterdir()
                   if f.is_file() and f.suffix.lower() in IMAGE_EXTENSIONS}

    unregistered = sorted(set(on_disk) - set(manifest))
    missing = sorted(set(manifest) - set(on_disk))
    shared = sorted(set(manifest) & set(on_disk))

    altered, undecodable, results = [], [], []
    if (verify_md5 or verify_decode) and shared:
        what = " + ".join(x for x, on in
                          [("checksums", verify_md5), ("image decode", verify_decode)] if on)
        print(f"  Verifying {what} for {len(shared):,} file(s)...", flush=True)
        todo = [(n, on_disk[n], verify_md5, verify_decode) for n in shared]
        with ThreadPoolExecutor(max_workers=workers) as ex:
            for name, digest, err in ex.map(inspect, todo):
                expected = manifest[name]["md5"]
                bad_md5 = verify_md5 and digest is not None and digest != expected
                if bad_md5:
                    altered.append((name, expected, digest))
                if err:
                    undecodable.append((name, err, manifest[name].get("mask_status", "")))
                results.append({"filename": name, "md5": digest or "",
                                "md5_matches_manifest": "" if not verify_md5 else int(not bad_md5),
                                "decode_error": err or ""})

    return unregistered, missing, altered, undecodable, fileless, results


def check_reconciliation():
    """Manifest <-> master_metadata: which pots are in one but not the other."""
    meta = {r["gpp_no"] for r in load_csv(METADATA_CSV) if r.get("gpp_no")}
    manifest = {r["gpp_no"] for r in load_csv(MANIFEST_CSV) if r.get("gpp_no")}
    return sorted(manifest - meta), sorted(meta - manifest)


# ── Report ────────────────────────────────────────────────────────────────────

def _section(title, items, fmt, limit=20, note=None):
    print(f"\n── {title} ──")
    if not items:
        print("  OK — none" + (f" ({note})" if note else ""))
        return 0
    for x in items[:limit]:
        print(fmt(x))
    if len(items) > limit:
        print(f"  ... and {len(items) - limit:,} more")
    return len(items)


def report(unregistered, missing, altered, undecodable, fileless,
           manifest_only, meta_only) -> int:
    issues = 0
    issues += _section("A. Files on OneDrive not in manifest (unregistered)",
                       unregistered, lambda n: f"  UNREGISTERED  {n}")
    issues += _section("B. Files in manifest missing from OneDrive",
                       missing, lambda n: f"  MISSING       {n}")
    issues += _section("C. Checksum mismatches (file altered since recorded)",
                       altered,
                       lambda t: f"  ALTERED       {t[0]}\n                expected {t[1]}\n                got      {t[2]}")

    n = _section("D. Files that do not decode as images (CORRUPT)",
                 undecodable,
                 lambda t: f"  CORRUPT       {t[0]}  [{t[1]}]"
                           + (f"  mask_status={t[2]}" if t[2] else ""))
    if undecodable:
        flagged = sum(1 for _, _, ms in undecodable if ms == "corrupt_original")
        print(f"\n  {flagged} of {len(undecodable)} already flagged mask_status=corrupt_original.")
        if flagged < len(undecodable):
            print(f"  {len(undecodable) - flagged} are NOT yet flagged — these are new corruption.")
        print("  Note: a corrupt file whose md5 matches the manifest passes check C.")
        # Already-known corruption is not new drift; only unflagged files are.
        n -= flagged
    issues += max(n, 0)

    print("\n── E. Manifest <-> master_metadata reconciliation ──")
    if manifest_only:
        print(f"  {len(manifest_only):,} pot(s) have a file but NO metadata row:")
        for g in manifest_only[:20]:
            print(f"    NO METADATA  {g}")
        issues += len(manifest_only)
    else:
        print("  OK — every manifest pot has a metadata row")
    if meta_only:
        print(f"  {len(meta_only):,} pot(s) have metadata but no manifest row "
              f"(expected: catalogue-only records, e.g. the African collection)")

    if fileless:
        print(f"\n  Note: {fileless:,} manifest row(s) carry no filename — "
              f"known metadata-only records, not drift.")

    print(f"\n{'CLEAN — no issues found.' if issues == 0 else f'{issues:,} issue(s) found.'}\n")
    return 0 if issues == 0 else 1


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    p = argparse.ArgumentParser(
        description="Validate Global Pot Project archive integrity.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Note: --regen was REMOVED. See the comment in this file.")
    p.add_argument("--no-md5", action="store_true", help="skip checksum verification")
    p.add_argument("--no-decode", action="store_true",
                   help="skip image decoding (won't detect corrupt-but-consistent files)")
    p.add_argument("--quick", action="store_true", help="skip both; structure checks only")
    p.add_argument("--workers", type=int, default=12)
    p.add_argument("--report-csv", type=Path, help="write per-file results to CSV")
    # --regen deliberately removed: intake_originals.update_manifest() rewrites the
    # manifest with only 7 columns and DROPS gpp_no, mask_status and mask_date.
    # Running it would destroy every mask-review decision in the corpus (78,115
    # `keep` flags as of 2026-07-28). A validator must never be able to do that.
    p.add_argument("--regen", action="store_true", help=argparse.SUPPRESS)
    args = p.parse_args()

    if args.regen:
        sys.exit(
            "--regen has been removed.\n\n"
            "intake_originals.update_manifest() writes only filename, path, md5,\n"
            "size_bytes, profile_present, metadata_present and clean_present. It DROPS\n"
            "gpp_no, mask_status and mask_date, so regenerating would erase every\n"
            "mask-review decision in the corpus. Fix update_manifest to preserve those\n"
            "columns before restoring this flag."
        )

    verify_md5 = not (args.no_md5 or args.quick)
    verify_decode = not (args.no_decode or args.quick)

    print("Validating...\n")
    unregistered, missing, altered, undecodable, fileless, results = check_files(
        verify_md5, verify_decode, args.workers)
    manifest_only, meta_only = check_reconciliation()

    if args.report_csv and results:
        with open(args.report_csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(results[0]))
            w.writeheader()
            w.writerows(results)
        print(f"  Per-file results written to {args.report_csv}")

    sys.exit(report(unregistered, missing, altered, undecodable, fileless,
                    manifest_only, meta_only))


if __name__ == "__main__":
    main()
