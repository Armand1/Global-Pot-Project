"""
Add date_earliest / date_latest / date_authority from legacy file:
  origin_metadata/athenian_agora_metadata/Extra Agora.xlsx

Join: legacy `id` -> `amph_<id>.lower()` in master.

Source file holds 115 vases with complete earliest_date_vase /
latest_date_vase / authority_date_vase. Of those, 111 match amph_* rows
in master; 4 H-prefix ids (H100, H126, H129, H442) are absent from
master and are SKIPPED for this pass (pending user check of images).

Current master state for the 111 matched rows:
  - date_earliest / date_latest already agree with legacy for 110 rows.
  - One row (amph_h128) has early/late swapped in master vs legacy.
  - date_authority is the generic "source" (103) or "source?" (8) —
    this is the placeholder the conventions memo says to replace
    whenever a specific citation is available.

Action (for all 111 matched rows):
  - Overwrite date_earliest, date_latest with legacy values
    (only actually changes amph_h128, fixing the swap).
  - Overwrite date_authority with the lowercased legacy authority
    (Brann 1962 / Rotroff 1997 / Rotroff 2006 /
     Sparkes, Talcott & Richter 1970).

Safety: for the authority overwrite we require the current value to be
"source" or "source?" — if anything else is found, the run aborts so
the user can investigate before clobbering a real citation.

Usage:
  python enrich_extra_agora.py           # dry run (default)
  python enrich_extra_agora.py --apply   # write + timestamped backup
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

ALLOWED_CURRENT_AUTH = {"source", "source?"}


def fmt_int(x):
    if pd.isna(x):
        return None
    return str(int(x))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true",
                    help="write changes (default is dry run)")
    args = ap.parse_args()

    # --- Load legacy ---
    legacy = pd.read_excel(LEGACY)
    legacy["gpp_no"] = ("amph_" + legacy["id"].astype(str)).str.lower()
    legacy["leg_e"] = legacy["earliest_date_vase"].apply(fmt_int)
    legacy["leg_l"] = legacy["latest_date_vase"].apply(fmt_int)
    legacy["leg_auth"] = legacy["authority_date_vase"].astype(str).str.lower()

    # --- Load master ---
    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)
    pre_shape = master.shape

    # Note: master currently has 1 duplicated gpp_no (met_48433 x2). That
    # breaks set_index(...).map lookups, so we use merge for the join.
    # None of our targets are met_* so the dup does not affect this pass.
    master_lookup = (
        master[["gpp_no", "date_earliest", "date_latest", "date_authority"]]
        .rename(columns={
            "date_earliest": "mast_e",
            "date_latest": "mast_l",
            "date_authority": "mast_auth",
        })
    )

    # --- Resolve matches ---
    merged = legacy.merge(master_lookup, on="gpp_no", how="left", indicator=True)
    matched = merged[merged["_merge"] == "both"].drop(columns="_merge").copy()
    missing = merged[merged["_merge"] == "left_only"]["gpp_no"].tolist()

    print(f"legacy rows:                 {len(legacy)}")
    print(f"matched in master:           {len(matched)}")
    print(f"skipped (not in master):     {len(missing)} -> {missing}")
    print()

    # --- Safety check: current authority must be a known placeholder ---
    bad_auth = matched[~matched["mast_auth"].isin(ALLOWED_CURRENT_AUTH)]
    if len(bad_auth):
        print(f"ABORT: {len(bad_auth)} matched rows have a non-placeholder "
              f"date_authority and would be clobbered:")
        print(bad_auth[["gpp_no", "mast_auth", "leg_auth"]].to_string(index=False))
        sys.exit(1)

    # --- Change summary ---
    e_changes = matched[matched["mast_e"] != matched["leg_e"]]
    l_changes = matched[matched["mast_l"] != matched["leg_l"]]
    a_changes = matched[matched["mast_auth"] != matched["leg_auth"]]

    print(f"date_earliest changes:       {len(e_changes)}")
    if len(e_changes):
        print(e_changes[["gpp_no", "mast_e", "leg_e", "mast_l", "leg_l"]].to_string(index=False))
    print()
    print(f"date_latest changes:         {len(l_changes)}")
    if len(l_changes):
        print(l_changes[["gpp_no", "mast_l", "leg_l"]].to_string(index=False))
    print()
    print(f"date_authority changes:      {len(a_changes)}")
    print("  new authority distribution (lowercased):")
    print(matched["leg_auth"].value_counts().to_string())
    print()

    if not args.apply:
        print("DRY RUN — no file written. Re-run with --apply to commit.")
        return

    # --- Backup ---
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}_extraAgora.csv")
    shutil.copy2(MASTER, backup)
    print(f"Backup written: {backup.name}")

    # --- Apply updates ---
    update_map = matched.set_index("gpp_no")[["leg_e", "leg_l", "leg_auth"]]
    ids = set(update_map.index)
    mask = master["gpp_no"].isin(ids)

    master.loc[mask, "date_earliest"] = (
        master.loc[mask, "gpp_no"].map(update_map["leg_e"])
    )
    master.loc[mask, "date_latest"] = (
        master.loc[mask, "gpp_no"].map(update_map["leg_l"])
    )
    master.loc[mask, "date_authority"] = (
        master.loc[mask, "gpp_no"].map(update_map["leg_auth"])
    )

    assert master.shape == pre_shape, (
        f"row/col count changed: {pre_shape} -> {master.shape}"
    )

    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Updated {mask.sum()} rows "
          f"(date_earliest: {len(e_changes)}, "
          f"date_latest: {len(l_changes)}, "
          f"date_authority: {len(a_changes)})")


if __name__ == "__main__":
    main()
