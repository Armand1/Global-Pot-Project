"""
Add region_made_found (and fix country_made_found) from legacy file:
  origin_metadata/amphora_project_metadata/gnathian and bucchero added metadata.xlsx

Scope:
  - region_made_found: overwrite ONLY where master currently holds "na", using
    a fixed mapping from (region_general_made, region_specific_made) -> master style.
  - country_made_found: fix two known errors
      * amph_ebm13  greece -> italy    (row is italy_central/etruria in legacy)
      * 18 Issa rows (amph_eag127..146) greece -> croatia  (Issa = modern Vis)

Companion to add_amph_gnathian_bucchero_authority.py, which handled date_authority.
Dates and all other fields are NOT touched.

Join key: legacy `id` (uppercase) -> `amph_` + lowercase  == master `gpp_no`.

Usage:
  python add_amph_gnathian_bucchero_regions.py           # dry run (default)
  python add_amph_gnathian_bucchero_regions.py --apply   # write + backup
"""
import argparse
import shutil
from datetime import datetime
from pathlib import Path
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
MASTER = REPO / "main_data" / "master_metadata.csv"
LEGACY = REPO / "metadata_related" / "origin_metadata" / "amphora_project_metadata" / "gnathian and bucchero added metadata.xlsx"

# (legacy region_general_made, legacy region_specific_made) -> master region_made_found
REGION_MAP = {
    ("italy_central", "etruria"): "central_etruria",
    ("italy_south",   "apulia"):  "south_apulia",
    ("italy_south",   "canosa"):  "south_apulia_canosa",
    ("balkans",       "issa"):    "balkans_issa",
}

# Country corrections keyed by gpp_no
COUNTRY_FIXES = {
    "amph_ebm13": ("greece", "italy"),    # master error: row is italy_central/etruria
    # Issa rows — all currently "greece" in master; Issa is modern Vis, Croatia
    **{f"amph_eag{n}": ("greece", "croatia")
       for n in [127,128,130,131,132,133,134,135,136,137,139,140,141,142,143,144,145,146]},
}

# culture_specific corrections keyed by gpp_no.
# ebm13 is a bucchero amphora from Etruria per the legacy file; culture_specific
# should match the other EBM rows, not "greek".
CULTURE_SPECIFIC_FIXES = {
    "amph_ebm13": ("greek", "italic_etruscan"),
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write changes (default is dry run)")
    args = ap.parse_args()

    legacy = pd.read_excel(LEGACY)
    legacy["gpp_no"] = "amph_" + legacy["id"].astype(str).str.lower()
    legacy["_region_new"] = legacy.apply(
        lambda r: REGION_MAP.get((r["region_general_made"], r["region_specific_made"])), axis=1
    )
    unmapped = legacy[legacy["_region_new"].isna()][["gpp_no","region_general_made","region_specific_made"]]
    if len(unmapped):
        raise SystemExit(f"Unmapped legacy region pairs:\n{unmapped.to_string(index=False)}")

    region_map = dict(zip(legacy["gpp_no"], legacy["_region_new"]))

    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)

    # --- region_made_found updates ---
    region_rows = master[master["gpp_no"].isin(region_map.keys())].copy()
    region_rows["new_region"] = region_rows["gpp_no"].map(region_map)
    non_na_region = region_rows[region_rows["region_made_found"] != "na"]
    if len(non_na_region):
        print("WARNING: some target rows already have a non-'na' region_made_found:")
        print(non_na_region[["gpp_no","region_made_found","new_region"]].to_string(index=False))
        print()

    print(f"legacy rows:                  {len(legacy)}")
    print(f"matched in master:            {len(region_rows)}")
    unmatched = sorted(set(region_map) - set(master["gpp_no"]))
    print(f"unmatched legacy gpp_no:      {unmatched}")
    print()
    print("=== Proposed region_made_found updates ===")
    print(region_rows[["gpp_no","country_made_found","region_made_found","new_region"]]
          .to_string(index=False))
    print()
    region_change_n = (region_rows["region_made_found"] != region_rows["new_region"]).sum()
    print(f"region rows that will change: {region_change_n}")

    # --- country_made_found fixes ---
    print()
    print("=== Proposed country_made_found fixes ===")
    country_preview = []
    for gpp, (expected_old, new) in COUNTRY_FIXES.items():
        cur_rows = master[master["gpp_no"] == gpp]
        if len(cur_rows) == 0:
            country_preview.append((gpp, "MISSING", new, "skip"))
            continue
        cur = cur_rows["country_made_found"].iloc[0]
        status = "ok" if cur == expected_old else f"UNEXPECTED (expected {expected_old}, got {cur})"
        country_preview.append((gpp, cur, new, status))
    cdf = pd.DataFrame(country_preview, columns=["gpp_no","current","new","status"])
    print(cdf.to_string(index=False))
    bad = cdf[~cdf["status"].isin(["ok","skip"])]
    if len(bad):
        raise SystemExit(f"\nABORTING — unexpected current country values:\n{bad.to_string(index=False)}")
    country_change_n = (cdf["status"] == "ok").sum()
    print(f"country rows that will change: {country_change_n}")

    # --- culture_specific fixes ---
    print()
    print("=== Proposed culture_specific fixes ===")
    cs_preview = []
    for gpp, (expected_old, new) in CULTURE_SPECIFIC_FIXES.items():
        cur_rows = master[master["gpp_no"] == gpp]
        if len(cur_rows) == 0:
            cs_preview.append((gpp, "MISSING", new, "skip"))
            continue
        cur = cur_rows["culture_specific"].iloc[0]
        status = "ok" if cur == expected_old else f"UNEXPECTED (expected {expected_old}, got {cur})"
        cs_preview.append((gpp, cur, new, status))
    csdf = pd.DataFrame(cs_preview, columns=["gpp_no","current","new","status"])
    print(csdf.to_string(index=False))
    bad_cs = csdf[~csdf["status"].isin(["ok","skip"])]
    if len(bad_cs):
        raise SystemExit(f"\nABORTING — unexpected current culture_specific:\n{bad_cs.to_string(index=False)}")
    cs_change_n = (csdf["status"] == "ok").sum()
    print(f"culture_specific rows that will change: {cs_change_n}")

    if not args.apply:
        print("\nDRY RUN — no file written. Re-run with --apply to commit.")
        return

    # Backup
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}.csv")
    shutil.copy2(MASTER, backup)
    print(f"\nBackup written: {backup.name}")

    # Apply region updates
    region_mask = master["gpp_no"].isin(region_map.keys())
    master.loc[region_mask, "region_made_found"] = master.loc[region_mask, "gpp_no"].map(region_map)

    # Apply country fixes
    for gpp, (expected_old, new) in COUNTRY_FIXES.items():
        mask = master["gpp_no"] == gpp
        if mask.any():
            master.loc[mask, "country_made_found"] = new

    # Apply culture_specific fixes
    for gpp, (expected_old, new) in CULTURE_SPECIFIC_FIXES.items():
        mask = master["gpp_no"] == gpp
        if mask.any():
            master.loc[mask, "culture_specific"] = new

    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Updated {region_change_n} region_made_found, {country_change_n} country_made_found, "
          f"{cs_change_n} culture_specific values.")


if __name__ == "__main__":
    main()
