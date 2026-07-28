"""
Enrich master_metadata from:
  origin_metadata/amphora_project_metadata/Bucchero.xlsx

Scope (bapd_* rows only — amph_ebm rows in this file are already enriched
by add_amph_gnathian_bucchero_authority.py):

  1. CVA rows (authority == "CVA"):
     - Verify master date_earliest/date_latest match legacy earliest_date/latest_date.
     - Where the dates match, overwrite master date_authority  "source" -> "cva".
     - If dates don't match, flag and skip (no write for that row).

  2. "no cva date" rows (authority == "no cva date"):
     - Master currently has date_earliest/date_latest = "na", date_authority = "na".
     - Write date_authority = "no cva date", date_earliest = "no_data",
       date_latest = "no_data".
     - Convention: "na" = don't know; "no_data" = looked, can't be known.

  3. Special case: bapd_9012075 has master dates = "na" but legacy holds valid
     CVA dates. Per user instruction, add the legacy dates but leave
     date_authority unchanged (remains "na").

Regions, culture, shape, etc. are deliberately NOT touched.
The anomaly row bapd_9032194 (legacy has reversed dates) is skipped.

Usage:
  python add_bapd_bucchero_authority.py           # dry run (default)
  python add_bapd_bucchero_authority.py --apply   # write + backup
"""
import argparse
import shutil
from datetime import datetime
from pathlib import Path
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
MASTER = REPO / "main_data" / "master_metadata.csv"
LEGACY = REPO / "metadata_related" / "origin_metadata" / "amphora_project_metadata" / "Bucchero.xlsx"


def fmt_int(x):
    """Legacy dates are floats like -700.0 — render as master's integer strings."""
    if pd.isna(x):
        return None
    return str(int(x))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write changes (default is dry run)")
    args = ap.parse_args()

    legacy = pd.read_excel(LEGACY)
    legacy["gpp_no"] = legacy["id"].astype(str).apply(
        lambda s: ("bapd_" + s) if s.strip().isdigit() else ("amph_" + s.strip().lower())
    )
    # Only bapd rows from this file
    legacy = legacy[legacy["gpp_no"].str.startswith("bapd_")].copy()

    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)
    master_ids = set(master["gpp_no"])
    legacy = legacy[legacy["gpp_no"].isin(master_ids)].copy()

    legacy["legacy_earliest"] = legacy["earliest_date"].apply(fmt_int)
    legacy["legacy_latest"]   = legacy["latest_date"].apply(fmt_int)

    m_sub = master.set_index("gpp_no").loc[legacy["gpp_no"]][
        ["date_earliest", "date_latest", "date_authority"]
    ].reset_index()
    merged = legacy[["gpp_no", "authority", "legacy_earliest", "legacy_latest"]].merge(
        m_sub, on="gpp_no", how="left"
    )

    # ---- Partition ----
    cva = merged[merged["authority"] == "CVA"].copy()
    no_cva = merged[merged["authority"] == "no cva date"].copy()
    other = merged[~merged["authority"].isin(["CVA", "no cva date"])]

    if len(other):
        print("WARNING: unexpected authority values in bapd subset:")
        print(other.to_string(index=False))
        print()

    # ---- CVA: congruence check ----
    cva["dates_match"] = (
        (cva["legacy_earliest"] == cva["date_earliest"]) &
        (cva["legacy_latest"]   == cva["date_latest"])
    )

    print(f"=== CVA rows: {len(cva)} ===")
    print(cva[["gpp_no","legacy_earliest","legacy_latest","date_earliest","date_latest",
               "date_authority","dates_match"]].to_string(index=False))
    incongruent = cva[~cva["dates_match"]]
    print()
    print(f"Date-congruent CVA rows: {cva['dates_match'].sum()}/{len(cva)}")
    if len(incongruent):
        print(f"\nINCONGRUENT (will be skipped — no write):")
        print(incongruent[["gpp_no","legacy_earliest","legacy_latest","date_earliest","date_latest"]].to_string(index=False))

    # CVA writes: only congruent ones, and only where current date_authority != "cva"
    cva_to_write = cva[cva["dates_match"] & (cva["date_authority"] != "cva")].copy()
    non_source = cva_to_write[cva_to_write["date_authority"] != "source"]
    if len(non_source):
        print(f"\nWARNING: CVA rows whose current date_authority is not 'source':")
        print(non_source[["gpp_no","date_authority"]].to_string(index=False))

    print(f"\nCVA date_authority writes planned: {len(cva_to_write)}")

    # ---- no cva date: set authority + 'no_data' dates ----
    print(f"\n=== 'no cva date' rows: {len(no_cva)} ===")
    print(no_cva[["gpp_no","date_earliest","date_latest","date_authority"]].to_string(index=False))
    # Safety: master should currently have na for these
    bad_no_cva = no_cva[
        (no_cva["date_earliest"] != "na") |
        (no_cva["date_latest"]   != "na") |
        (no_cva["date_authority"] != "na")
    ]
    if len(bad_no_cva):
        print(f"\nWARNING: 'no cva date' rows whose current state is not all-'na':")
        print(bad_no_cva.to_string(index=False))
    print(f"\n'no cva date' rows to write: {len(no_cva)}")
    print("  -> date_earliest   = 'no_data'")
    print("  -> date_latest     = 'no_data'")
    print("  -> date_authority  = 'no cva date'")

    # ---- Special case: bapd_9012075 ----
    # Master has na/na dates; legacy has CVA-sourced dates.
    # Add dates; leave date_authority unchanged (remains "na").
    SPECIAL_ID = "bapd_9012075"
    special_row = cva[cva["gpp_no"] == SPECIAL_ID]
    special_plan = None
    if len(special_row):
        r = special_row.iloc[0]
        print(f"\n=== Special case: {SPECIAL_ID} ===")
        print(f"  current: date_earliest={r['date_earliest']}, date_latest={r['date_latest']}, date_authority={r['date_authority']}")
        print(f"  legacy:  earliest={r['legacy_earliest']}, latest={r['legacy_latest']}")
        if r["date_earliest"] == "na" and r["date_latest"] == "na":
            special_plan = (r["legacy_earliest"], r["legacy_latest"])
            print(f"  -> will write dates {special_plan}, date_authority unchanged")
        else:
            print(f"  -> current dates are not 'na'; SKIPPING")

    if not args.apply:
        print("\nDRY RUN — no file written. Re-run with --apply to commit.")
        return

    # Backup
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}.csv")
    shutil.copy2(MASTER, backup)
    print(f"\nBackup written: {backup.name}")

    # Apply CVA writes
    cva_ids = set(cva_to_write["gpp_no"])
    master.loc[master["gpp_no"].isin(cva_ids), "date_authority"] = "cva"

    # Apply 'no cva date' writes
    nc_ids = set(no_cva["gpp_no"])
    mask_nc = master["gpp_no"].isin(nc_ids)
    master.loc[mask_nc, "date_earliest"]   = "no_data"
    master.loc[mask_nc, "date_latest"]     = "no_data"
    master.loc[mask_nc, "date_authority"]  = "no cva date"

    # Apply special case
    special_written = 0
    if special_plan is not None:
        mask_sp = master["gpp_no"] == SPECIAL_ID
        master.loc[mask_sp, "date_earliest"] = special_plan[0]
        master.loc[mask_sp, "date_latest"]   = special_plan[1]
        special_written = int(mask_sp.sum())

    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Updated {len(cva_ids)} CVA rows, {len(nc_ids)} 'no cva date' rows, "
          f"and {special_written} special-case row.")


if __name__ == "__main__":
    main()
