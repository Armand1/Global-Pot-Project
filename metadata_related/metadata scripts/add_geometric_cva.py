"""
Add date_authority (and, where appropriate, dates) from legacy file:
  origin_metadata/amphora_project_metadata/Geometric_050422.xlsx

Scope for this script: ONLY rows whose legacy `authority == 'CVA'`.
Cook GPP and other authorities in the same file are handled separately.

Join: legacy numeric `id` -> BOTH `bapd_<id>` and `amph_<id>` in master.
The Geometric corpus is fully BAPD/amph duplicated (confirmed from prior
checks), so each matched legacy row updates two master rows.

Per-row classification and action:

  Bucket A — dates already match legacy:
    Current master date_authority is 'source'.
    Action: write date_authority = 'cva'. Dates untouched.

  Bucket B — master has the generic Geometric range (-900/-700) + 'fabric':
    Legacy provides per-pot CVA dates that are strictly tighter.
    Action: write date_earliest, date_latest, date_authority='cva'.
    This is the first case where existing non-'na' master dates are
    overwritten — authorised by the user (2026-04-10).

  Bucket C — everything else (master has some other specific date that
    doesn't match legacy; primarily the -1050/-900 Protogeometric rows):
    Action: SKIPPED. The user is investigating these manually.

Usage:
  python add_geometric_cva.py           # dry run (default)
  python add_geometric_cva.py --apply   # write + backup
"""
import argparse
import shutil
from datetime import datetime
from pathlib import Path
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
MASTER = REPO / "main_data" / "master_metadata.csv"
LEGACY = (
    REPO
    / "metadata_related"
    / "origin_metadata"
    / "amphora_project_metadata"
    / "Geometric_050422.xlsx"
)

GENERIC_RANGE = ("-900", "-700")
GENERIC_AUTH = "fabric"


def fmt_int(x):
    if pd.isna(x):
        return None
    return str(int(x))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write changes (default is dry run)")
    ap.add_argument("--bucket", choices=["A", "B", "all"], default="all",
                    help="which bucket to write (default: all)")
    args = ap.parse_args()

    legacy = pd.read_excel(LEGACY)
    legacy = legacy[legacy["authority"] == "CVA"].copy()
    legacy["id"] = legacy["id"].astype(str)
    legacy["leg_e"] = legacy["earliest_date"].apply(fmt_int)
    legacy["leg_l"] = legacy["latest_date"].apply(fmt_int)

    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)
    mids = set(master["gpp_no"])
    m_idx = master.set_index("gpp_no")

    # Build target table: both prefixes, only if present in master.
    rows = []
    missing = []
    for _, r in legacy.iterrows():
        hit_any = False
        for prefix in ("bapd_", "amph_"):
            gid = prefix + r["id"]
            if gid in mids:
                rows.append(
                    {
                        "gpp_no": gid,
                        "leg_e": r["leg_e"],
                        "leg_l": r["leg_l"],
                        "mast_e": m_idx.at[gid, "date_earliest"],
                        "mast_l": m_idx.at[gid, "date_latest"],
                        "mast_auth": m_idx.at[gid, "date_authority"],
                    }
                )
                hit_any = True
        if not hit_any:
            missing.append(r["id"])

    t = pd.DataFrame(rows)

    def classify(r):
        if r["leg_e"] is None or r["leg_l"] is None:
            return "skip_legacy_incomplete"
        if r["mast_e"] == r["leg_e"] and r["mast_l"] == r["leg_l"]:
            return "A_auth_only"
        if r["mast_e"] == GENERIC_RANGE[0] and r["mast_l"] == GENERIC_RANGE[1] and r["mast_auth"] == GENERIC_AUTH:
            return "B_date_and_auth"
        return "C_skip_investigate"

    t["bucket"] = t.apply(classify, axis=1)

    print(f"legacy CVA rows:              {len(legacy)}")
    print(f"legacy ids not in master:     {missing}")
    print(f"target rows (bapd + amph):    {len(t)}")
    print()
    print("Bucket counts:")
    print(t["bucket"].value_counts())
    print()

    a = t[t["bucket"] == "A_auth_only"].copy()
    b = t[t["bucket"] == "B_date_and_auth"].copy()
    c = t[t["bucket"] == "C_skip_investigate"].copy()

    print(f"=== Bucket A — authority only (source -> cva): {len(a)} ===")
    print(a[["gpp_no", "leg_e", "leg_l", "mast_e", "mast_l", "mast_auth"]].to_string(index=False))
    # Safety: current auth should be 'source'
    non_source = a[a["mast_auth"] != "source"]
    if len(non_source):
        print(f"WARNING: {len(non_source)} bucket-A rows whose current auth is NOT 'source':")
        print(non_source.to_string(index=False))
    print()

    print(f"=== Bucket B — overwrite generic with tight CVA dates + auth: {len(b)} ===")
    print(b[["gpp_no", "leg_e", "leg_l", "mast_e", "mast_l", "mast_auth"]].to_string(index=False))
    print()

    print(f"=== Bucket C — skipped (user investigating): {len(c)} ===")
    print(c[["gpp_no", "leg_e", "leg_l", "mast_e", "mast_l", "mast_auth"]].to_string(index=False))
    print()

    if not args.apply:
        print("DRY RUN — no file written. Re-run with --apply to commit.")
        return

    # Backup
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}.csv")
    shutil.copy2(MASTER, backup)
    print(f"Backup written: {backup.name}")

    a_written = 0
    b_written = 0

    # Bucket A: authority only
    if args.bucket in ("A", "all"):
        a_ids = set(a["gpp_no"])
        master.loc[master["gpp_no"].isin(a_ids), "date_authority"] = "cva"
        a_written = len(a_ids)

    # Bucket B: dates + authority. Per-row because values differ.
    if args.bucket in ("B", "all"):
        b_map = {r["gpp_no"]: (r["leg_e"], r["leg_l"]) for _, r in b.iterrows()}
        b_ids = set(b_map)
        mask_b = master["gpp_no"].isin(b_ids)
        master.loc[mask_b, "date_earliest"] = master.loc[mask_b, "gpp_no"].map(lambda g: b_map[g][0])
        master.loc[mask_b, "date_latest"]   = master.loc[mask_b, "gpp_no"].map(lambda g: b_map[g][1])
        master.loc[mask_b, "date_authority"] = "cva"
        b_written = len(b_ids)

    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Bucket A updates: {a_written} rows (authority only)")
    print(f"Bucket B updates: {b_written} rows (dates + authority)")


if __name__ == "__main__":
    main()
