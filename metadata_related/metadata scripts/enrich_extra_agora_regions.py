"""
Add region_made_found from legacy file:
  origin_metadata/athenian_agora_metadata/Extra Agora.xlsx

Mapping: legacy `region_specific_made` -> master `region_made_found`.
Values are copied verbatim, including any `?` query marks
(e.g. 'corinth?', 'corinth/boeotia?').

Join: legacy `id` -> `amph_<id>.lower()` in master. 111 of 115 legacy
rows match (the 4 missing H-prefix ids are confirmed non-existent and
skipped).

Source value distribution for matched rows:
  athens           94
  (blank)          10   <- left untouched in master
  corinth?          3
  corinth           1
  macedonia?        1
  corinth/boeotia?  1
  crete             1

Safety: the script only writes to rows whose current
`region_made_found == "na"` (the placeholder). If any matched row
already has a real value, the run aborts so nothing gets clobbered.

Usage:
  python enrich_extra_agora_regions.py           # dry run (default)
  python enrich_extra_agora_regions.py --apply   # write + timestamped backup
"""
import argparse
import shutil
import sys
from datetime import datetime
from pathlib import Path
import pandas as pd

REPO = Path(__file__).resolve().parents[2]
MASTER = REPO / "main_data" / "master_metadata.csv"
LEGACY = (
    REPO
    / "metadata_related"
    / "origin_metadata"
    / "athenian_agora_metadata"
    / "Extra Agora.xlsx"
)

PLACEHOLDER = "na"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true",
                    help="write changes (default is dry run)")
    args = ap.parse_args()

    # --- Load legacy ---
    legacy = pd.read_excel(LEGACY)
    legacy["gpp_no"] = ("amph_" + legacy["id"].astype(str)).str.lower()
    legacy["leg_region"] = legacy["region_specific_made"]

    # Drop rows with blank/NaN region_specific_made — nothing to write.
    has_val = legacy["leg_region"].notna() & (legacy["leg_region"].astype(str).str.strip() != "")
    legacy_usable = legacy[has_val].copy()
    legacy_blank = legacy[~has_val]
    print(f"legacy rows total:           {len(legacy)}")
    print(f"  with region_specific_made: {len(legacy_usable)}")
    print(f"  blank (skipped):           {len(legacy_blank)}")
    print()

    # --- Load master ---
    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)
    pre_shape = master.shape

    master_lookup = master[["gpp_no", "region_made_found"]].rename(
        columns={"region_made_found": "mast_region"}
    )

    merged = legacy_usable.merge(master_lookup, on="gpp_no",
                                 how="left", indicator=True)
    matched = merged[merged["_merge"] == "both"].drop(columns="_merge").copy()
    missing = merged[merged["_merge"] == "left_only"]["gpp_no"].tolist()

    print(f"matched in master:           {len(matched)}")
    if missing:
        print(f"not in master (skipped):     {len(missing)} -> {missing}")
    print()

    # --- Safety check ---
    bad = matched[matched["mast_region"] != PLACEHOLDER]
    if len(bad):
        print(f"ABORT: {len(bad)} rows already have a non-placeholder "
              f"region_made_found and would be clobbered:")
        print(bad[["gpp_no", "mast_region", "leg_region"]].to_string(index=False))
        sys.exit(1)

    # --- Change summary ---
    print("Planned writes (region_made_found <- region_specific_made):")
    print(matched["leg_region"].value_counts().to_string())
    print()

    if not args.apply:
        print("DRY RUN — no file written. Re-run with --apply to commit.")
        return

    # --- Backup ---
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}_extraAgoraRegions.csv")
    shutil.copy2(MASTER, backup)
    print(f"Backup written: {backup.name}")

    # --- Apply ---
    region_map = dict(zip(matched["gpp_no"], matched["leg_region"]))
    mask = master["gpp_no"].isin(region_map)
    master.loc[mask, "region_made_found"] = (
        master.loc[mask, "gpp_no"].map(region_map)
    )

    assert master.shape == pre_shape, (
        f"row/col count changed: {pre_shape} -> {master.shape}"
    )

    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Updated {mask.sum()} rows")


if __name__ == "__main__":
    main()
