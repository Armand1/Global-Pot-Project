"""
Add date_authority from legacy file:
  origin_metadata/amphora_project_metadata/gnathian and bucchero added metadata.xlsx

Scope: only overwrite `date_authority` for rows where master currently has "na".
Source key: legacy `id` (uppercase) -> `amph_` + lowercase  == master `gpp_no`.
Authority values are lowercased before writing.

Dates in master already match legacy exactly — no date fields are touched.
Region fields are deliberately NOT touched here.

Usage:
  python add_amph_gnathian_bucchero_authority.py           # dry run (default)
  python add_amph_gnathian_bucchero_authority.py --apply   # write + backup
"""
import argparse
import shutil
from datetime import datetime
from pathlib import Path
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
MASTER = REPO / "main_data" / "master_metadata.csv"
LEGACY = REPO / "metadata_related" / "origin_metadata" / "amphora_project_metadata" / "gnathian and bucchero added metadata.xlsx"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write changes (default is dry run)")
    args = ap.parse_args()

    legacy = pd.read_excel(LEGACY)
    legacy["gpp_no"] = "amph_" + legacy["id"].astype(str).str.lower()
    legacy["authority_lc"] = legacy["authority"].astype(str).str.lower()

    # Preserve literal "na" strings in master; do not coerce to NaN on read.
    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)

    auth_map = dict(zip(legacy["gpp_no"], legacy["authority_lc"]))

    mask = master["gpp_no"].isin(auth_map.keys())
    target = master.loc[mask].copy()
    target["new_authority"] = target["gpp_no"].map(auth_map)

    # Safety check: we only want to overwrite "na" placeholders.
    non_na = target[target["date_authority"] != "na"]
    if len(non_na):
        print(f"WARNING: {len(non_na)} target rows already have a non-'na' date_authority:")
        print(non_na[["gpp_no", "date_authority", "new_authority"]].to_string(index=False))
        print()

    print(f"legacy rows:                  {len(legacy)}")
    print(f"matched in master:            {mask.sum()}")
    print(f"unmatched legacy gpp_no:      "
          f"{sorted(set(auth_map) - set(master['gpp_no']))}")
    print()
    print("Proposed updates:")
    print(target[["gpp_no", "date_authority", "new_authority"]].to_string(index=False))
    print()
    print(f"rows that will change: {(target['date_authority'] != target['new_authority']).sum()}")

    if not args.apply:
        print("\nDRY RUN — no file written. Re-run with --apply to commit.")
        return

    # Backup
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}.csv")
    shutil.copy2(MASTER, backup)
    print(f"\nBackup written: {backup.name}")

    # Apply
    master.loc[mask, "date_authority"] = master.loc[mask, "gpp_no"].map(auth_map)
    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Updated {mask.sum()} rows.")


if __name__ == "__main__":
    main()
