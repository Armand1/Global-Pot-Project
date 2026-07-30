#!/usr/bin/env python3
"""
intake.py — Register new images into the Global Pot Project.

Usage:
    python scripts/intake.py <source_folder> [--source-desc "description"]

For each image in <source_folder>:
  - Derives gpp_no from filename stem (e.g. af_51.jpg → af_51)
  - Looks up the gpp_no in data/master_metadata.csv
  - Copies the file to OneDrive/.../images/originals/
  - Verifies the copy with MD5 checksum
  - Updates tracking columns in master_metadata.csv
  - Regenerates the originals manifest
"""

import argparse
import csv
import hashlib
import shutil
import sys
from datetime import date
from pathlib import Path

# ── Paths ─────────────────────────────────────────────────────────────────────

REPO_ROOT = Path(__file__).resolve().parent.parent
ONEDRIVE_ROOT = (
    Path.home()
    / "Library/CloudStorage/OneDrive-ImperialCollegeLondon"
)
ONEDRIVE_GPP = ONEDRIVE_ROOT / "Global Pot Project  Master"
ORIGINALS_DIR = ONEDRIVE_GPP / "images" / "originals"
CLEAN_DIR = ONEDRIVE_GPP / "images" / "clean" / "pots_clean"
METADATA_CSV = REPO_ROOT / "main_data" / "master_metadata.csv"
MANIFESTS_DIR = REPO_ROOT / "main_data"

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".tif", ".tiff"}

# Sentinels master_metadata.csv uses in place of a value: `na` = unknown,
# `no_data` = known absent (ARCHITECTURE.md, "Master Metadata CSV"). They are
# truthy strings, so a bare truth test on original_path reads them as evidence
# that a pot's image is already registered. It is not.
UNSET_VALUES = {"", "na", "no_data"}

# Tracking columns intake writes into master_metadata.csv. All of these must
# already exist in the file's 30-column schema — intake must never invent new
# columns. (`cleaned_path` and `metadata_complete` were listed here but do not
# exist in master_metadata; writing them appended two spurious columns to a
# 131,689-row file. Cleanliness of the manifest is tracked by `clean_present`
# and `metadata_present` in originals_manifest.csv, not here.)
TRACKING_COLUMNS = [
    "original_filename",
    "original_path",
    "date_accessioned",
    "source",
    "notes",
]


# ── Utilities ─────────────────────────────────────────────────────────────────

def md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def load_metadata(csv_path: Path) -> tuple[list[dict], list[str]]:
    if not csv_path.exists():
        return [], []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        fieldnames = list(reader.fieldnames or [])
    return rows, fieldnames


def save_metadata(csv_path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


# load_profiled_ids() was removed. It read the profile store to recompute
# `profile_present`, which silently reverted QC decisions to reject a profile:
# a pot whose profile had been rejected would be re-flagged as profiled simply
# because a contour still existed. `profile_present` is a curated value and is
# now carried forward by update_manifest, never derived. The canonical profile
# store also no longer lives in this repo — see ARCHITECTURE.md "Profile Store".


def is_registered(row: dict) -> bool:
    """Has this pot's image already been taken in?

    True only when original_path holds a real path. Every hand-curated legacy
    row predates the intake pipeline and carries original_path='na', so testing
    the field for truthiness alone (`if row.get("original_path")`) reports all
    of them as already registered and skips copying their images without
    copying anything -- the failure looks exactly like success. That is how
    amph_so7 came to be reported "already registered" on 2026-07-30 while no
    file had reached OneDrive.
    """
    return str(row.get("original_path", "")).strip().lower() not in UNSET_VALUES


def load_metadata_ids(metadata_csv: Path) -> set[str]:
    """Return the set of gpp_nos that have a row in master_metadata.csv."""
    ids = set()
    if not metadata_csv.exists():
        return ids
    with open(metadata_csv, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            ids.add(row["gpp_no"])
    return ids


def load_clean_ids(clean_dir: Path) -> set[str]:
    """Return the set of gpp_nos that have a manually cleaned image."""
    if not clean_dir.exists():
        return set()
    return {f.stem for f in clean_dir.iterdir()
            if f.is_file() and f.suffix.lower() in IMAGE_EXTENSIONS}


MANIFEST_COLUMNS = ["filename", "path", "md5", "size_bytes", "profile_present",
                    "metadata_present", "clean_present", "gpp_no", "mask_status",
                    "mask_date"]

# Columns that record human or QC decisions. They are PRIMARY DATA and can never
# be recomputed from the files on disk. update_manifest carries them forward
# untouched for every pot it already knows about.
CURATED_COLUMNS = ["profile_present", "metadata_present", "mask_status", "mask_date"]


def update_manifest(originals_dir: Path, manifests_dir: Path, new_files=None) -> Path:
    """Refresh the manifest against the files on disk, preserving all curation.

    This is an UPDATE, not a rebuild. For a pot already in the manifest it
    refreshes only the physical facts (path, size, and md5 when asked) and
    carries every curated column forward unchanged.

    Why it works this way — three ways the previous version destroyed data:

      1. It wrote only 7 columns, DROPPING gpp_no, mask_status and mask_date.
         That would have erased every mask-review decision in the corpus
         (78,115 `keep` flags as of 2026-07-28).
      2. It recomputed profile_present from a parquet, so QC decisions to
         *reject* a profile were silently reverted. metadata_present was
         likewise recomputed, though it records completeness, not existence.
      3. It iterated over files on disk only, so manifest rows with no file --
         the 825 lost African records -- were dropped entirely.

    Only genuinely new files get freshly derived values. `new_files` limits
    re-hashing to those filenames; pass None to re-hash everything.
    """
    manifests_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = manifests_dir / "originals_manifest.csv"

    # Load the whole existing manifest, not just checksums.
    existing: dict[str, dict] = {}
    fileless: list[dict] = []
    if manifest_path.exists():
        with open(manifest_path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                if row.get("filename"):
                    existing[row["filename"]] = row
                else:
                    fileless.append(row)          # metadata-only rows: keep verbatim

    metadata_ids = load_metadata_ids(METADATA_CSV)
    clean_ids = load_clean_ids(CLEAN_DIR)

    entries, recomputed, reused, added = [], 0, 0, 0
    if originals_dir.exists():
        for f in sorted(originals_dir.iterdir()):
            if not (f.is_file() and f.suffix.lower() in IMAGE_EXTENSIONS):
                continue
            gpp_no = f.stem
            prev = existing.get(f.name)

            if prev is not None and not (new_files is None or f.name in new_files):
                checksum = prev.get("md5", "")
                reused += 1
            else:
                checksum = md5(f)
                recomputed += 1

            try:
                rel = str(f.relative_to(ONEDRIVE_ROOT))
            except ValueError:
                # Archive not under the expected OneDrive root (relocated, or a
                # test fixture). Record the absolute path rather than crashing.
                rel = str(f)

            row = {
                "filename": f.name,
                "path": rel,
                "md5": checksum,
                "size_bytes": f.stat().st_size,
                "gpp_no": prev.get("gpp_no") or gpp_no if prev else gpp_no,
                "clean_present": 1 if gpp_no in clean_ids else 0,
            }
            if prev is not None:
                # Carry curation forward untouched.
                for col in CURATED_COLUMNS:
                    row[col] = prev.get(col, "")
            else:
                # Genuinely new pot: no curation exists yet.
                added += 1
                row["profile_present"] = 0
                row["metadata_present"] = 1 if gpp_no in metadata_ids else 0
                row["mask_status"] = ""
                row["mask_date"] = ""
            entries.append(row)

    seen = {e["filename"] for e in entries}
    orphaned = [r for n, r in existing.items() if n not in seen]

    # Rows whose file is gone are kept, not silently deleted. Losing a file is a
    # fact to investigate (see validate_originals.py section B), not a reason to
    # discard its curation.
    entries.extend(orphaned)
    entries.extend(fileless)

    with open(manifest_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=MANIFEST_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for e in entries:
            writer.writerow({c: e.get(c, "") for c in MANIFEST_COLUMNS})

    print(f"  Manifest: {len(entries):,} rows "
          f"({added:,} new, {reused:,} checksums reused, {recomputed:,} recomputed, "
          f"{len(orphaned):,} kept with missing file, {len(fileless):,} metadata-only)")
    print(f"  Written: {manifest_path}")
    return manifest_path


# ── Main logic ────────────────────────────────────────────────────────────────

def intake(source_folder: Path, source_desc: str) -> None:
    images = sorted(
        f for f in source_folder.iterdir()
        if f.is_file() and f.suffix.lower() in IMAGE_EXTENSIONS
    )
    if not images:
        print(f"No image files found in {source_folder}")
        return

    print(f"Found {len(images)} image(s) in {source_folder}\n")

    rows, fieldnames = load_metadata(METADATA_CSV)

    # Ensure tracking columns are present
    for col in TRACKING_COLUMNS:
        if col not in fieldnames:
            fieldnames.append(col)
            for row in rows:
                row.setdefault(col, "")

    metadata_index = {row["gpp_no"]: row for row in rows}

    ORIGINALS_DIR.mkdir(parents=True, exist_ok=True)

    today = date.today().isoformat()
    registered = 0
    skipped = 0
    errors = []

    for img in images:
        gpp_no = img.stem
        dest = ORIGINALS_DIR / img.name

        # Skip if already fully registered
        if gpp_no in metadata_index and is_registered(metadata_index[gpp_no]):
            print(f"  SKIP   {img.name} — already registered")
            skipped += 1
            continue

        if gpp_no not in metadata_index:
            print(f"  WARN   {img.name} — gpp_no '{gpp_no}' not in metadata, registering anyway")

        # Copy to OneDrive (or verify if already there)
        if dest.exists():
            if md5(img) != md5(dest):
                errors.append(
                    f"{img.name}: file already exists on OneDrive but checksums differ — skipping"
                )
                continue
            print(f"  EXISTS {img.name} — already on OneDrive, updating metadata only")
        else:
            print(f"  COPY   {img.name} → {dest}")
            shutil.copy2(img, dest)
            if md5(img) != md5(dest):
                dest.unlink()
                errors.append(
                    f"{img.name}: checksum mismatch after copy — removed from destination"
                )
                continue

        rel_path = str(dest.relative_to(ONEDRIVE_ROOT))

        if gpp_no in metadata_index:
            row = metadata_index[gpp_no]
        else:
            row = {col: "" for col in fieldnames}
            row["gpp_no"] = gpp_no
            rows.append(row)
            metadata_index[gpp_no] = row

        row["original_filename"] = img.name
        row["original_path"] = rel_path
        row["date_accessioned"] = today
        row["source"] = source_desc

        registered += 1

    save_metadata(METADATA_CSV, rows, fieldnames)
    update_manifest(ORIGINALS_DIR, MANIFESTS_DIR, new_files=set(img.name for img in images))

    print(f"\nDone.  Registered: {registered}  Skipped: {skipped}  Errors: {len(errors)}")
    if errors:
        print("\nErrors:")
        for e in errors:
            print(f"  {e}")
    if registered > 0:
        print(
            "\nNext: git add data/ && git commit -m "
            f"'intake: register {registered} image(s) from {source_desc or source_folder.name}'"
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Intake new images into the Global Pot Project."
    )
    parser.add_argument("source", type=Path, help="Folder containing new images")
    parser.add_argument(
        "--source-desc", default="", help="Short description of the image source"
    )
    args = parser.parse_args()

    if not args.source.is_dir():
        print(f"Error: '{args.source}' is not a directory", file=sys.stderr)
        sys.exit(1)

    intake(args.source, args.source_desc)


if __name__ == "__main__":
    main()
