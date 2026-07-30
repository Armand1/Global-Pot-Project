#!/usr/bin/env python3
"""
add_amph_so7.py — Create the master_metadata.csv row for amph_so7.

amph_so7 is British Museum 1848,0619.9, an SOS amphora found at Vulci and made
in Attica. It is the seventh member of the SOS set used by the amphora phylogeny
(with amph_b23, amph_so1, amph_b24, amph_so2, amph_so6 and bapd_9018333).

Why it needs a new gpp_no rather than an edit to an existing row: this vase was
the pre-2026 amphora collection's "SO1", but its *image* and its *metadata* came
apart. The image filed as amph_so1 is the Phaleron pot, and amph_so1's row has
since been corrected to describe that pot (accession `phaleron`, -710/-690).
That left this vase's metadata — accession BM1848.6_19.9, provenance Vulci,
height 68 cm, Johnston & Jones 1978, -625/-575 — orphaned, surviving only in
`Amphora_phylogeny/Making amphora types/07_2026_SOS amphorae/initial review/
sos_candidates_metadata.csv`. The values below are recovered from that file, not
invented.

Descriptive fields only. The four tracking fields (original_filename,
original_path, date_accessioned, source) are deliberately left as `na` for
intake_originals.py to fill when it copies the image to OneDrive — that is the
only thing entitled to write them.

Conventions (ARCHITECTURE.md, "Master Metadata CSV"): `na` = unknown,
`no_data` = known absent, date_authority lowercase, read with the csv module so
nothing is coerced. Values mirror amph_so2/amph_so6 field for field.

Usage:
    python3 metadata_related/add_amph_so7.py [--dry-run]
"""

import argparse
import csv
import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
METADATA_CSV = REPO_ROOT / "main_data" / "master_metadata.csv"

GPP_NO = "amph_so7"

NEW_ROW = {
    "gpp_no": GPP_NO,
    "collection": "amphora_collection",
    "accession_number": "1848,0619.9",
    "culture_general": "european",
    "culture_specific": "greek",
    "continent_made_found": "europe",
    "country_made_found": "greece",
    # The corpus conflates made-with-found in one column; the SOS set is keyed
    # on manufacture (all five siblings are attica_athens) and the findspot goes
    # to region_notes. Getting this wrong is what kept so1/so2/so6 out of the
    # amphora domain filter until 2026-07-29.
    "region_made_found": "attica_athens",
    "date_earliest": "-625",
    "date_latest": "-575",
    "date_authority": "johnston and jones 1978",
    "period_general": "iron_age",
    "period_specific": "archaic",
    "material": "pottery",
    "technique": "no_decoration",
    "ware": "plain-ware",
    "shape_general": "amphora",
    "shape_specific": "sos",
    "dimensions": "68",
    "maker": "na",
    "description": "object_type: amphora_storage",
    "period": "na",
    "N_gpp_no": "1",
    "region_notes": "found at vulci, italy; made in attica",
    "original_filename": "na",
    "original_path": "na",
    "date_accessioned": "na",
    "source": "na",
    "notes": (
        "sos amphora; legacy id so1 of the pre-2026 amphora collection, whose "
        "metadata became attached to the phaleron pot now recorded as amph_so1; "
        "accession also cited as bm1848.6-19.9; two plate scans of this vase are "
        "retained in the sos project folder"
    ),
    "period_notes": "",
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true",
                    help="Report what would change and write nothing.")
    args = ap.parse_args()

    with open(METADATA_CSV, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fieldnames = list(reader.fieldnames or [])
        rows = list(reader)

    # Refuse rather than silently duplicate or overwrite.
    if any(r["gpp_no"] == GPP_NO for r in rows):
        sys.exit(f"ERROR: {GPP_NO} already has a row in {METADATA_CSV.name}. "
                 "Nothing written.")

    unknown = set(NEW_ROW) - set(fieldnames)
    missing = set(fieldnames) - set(NEW_ROW)
    if unknown:
        sys.exit(f"ERROR: not in the schema, refusing to invent columns: "
                 f"{sorted(unknown)}")
    if missing:
        sys.exit(f"ERROR: schema columns left unset: {sorted(missing)}")

    print(f"{METADATA_CSV.name}: {len(rows):,} rows -> {len(rows) + 1:,}")
    for col in fieldnames:
        print(f"  {col:22s} {NEW_ROW[col]!r}")

    if args.dry_run:
        print("\nDry run — nothing written.")
        return

    backup = METADATA_CSV.with_suffix(".csv.bak_add_amph_so7")
    shutil.copy2(METADATA_CSV, backup)
    print(f"\nBackup: {backup.name}")

    rows.append(NEW_ROW)
    with open(METADATA_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    print(f"Wrote {GPP_NO}.")
    print("\nNext: stage the image as amph_so7.jpg and run "
          "originals_image_related/intake_originals.py on the staging folder.")


if __name__ == "__main__":
    main()
