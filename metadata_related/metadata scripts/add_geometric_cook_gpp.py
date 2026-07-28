"""
Add date_authority (and optionally dates) for 'Cook GPP; no cva date'
rows in:
  origin_metadata/amphora_project_metadata/Geometric_050422.xlsx

Three parts to this bucket; apply them individually via --part.

  Part 1 — legacy dates already match master dates, current master
  authority is 'fabric'. Action: overwrite authority 'fabric' -> 'cook gpp'.
  Dates untouched. 316 target rows expected (163 legacy rows × 2 prefixes).

  Part 2 — master has the wider Protogeometric range -1050/-900 + 'fabric';
  legacy has Cook's -1030/-900. Action: overwrite dates to legacy values
  AND authority to 'cook gpp'. 38 target rows expected.

  Part 3 — master has na/na + na; legacy supplies Cook GPP dates
  (-900/-700 or -1030/-900). Action: write legacy dates + authority
  'cook gpp'. 14 target rows expected.

Join: legacy numeric `id` -> BOTH `bapd_<id>` and `amph_<id>` in master.

Usage:
  python add_geometric_cook_gpp.py                     # dry run (all parts)
  python add_geometric_cook_gpp.py --part 1 --apply    # write part 1
  python add_geometric_cook_gpp.py --part 2 --apply    # write part 2
  python add_geometric_cook_gpp.py --part 3 --apply    # write part 3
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

LEGACY_AUTH = "Cook GPP; no cva date"
NEW_AUTH = "cook gpp"


def fmt_int(x):
    if pd.isna(x):
        return None
    return str(int(x))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write changes (default is dry run)")
    ap.add_argument("--part", choices=["1", "2", "3", "all"], default="all",
                    help="which part to write (default: all handled parts)")
    args = ap.parse_args()

    legacy = pd.read_excel(LEGACY)
    legacy = legacy[legacy["authority"] == LEGACY_AUTH].copy()
    legacy["id"] = legacy["id"].astype(str)
    legacy["leg_e"] = legacy["earliest_date"].apply(fmt_int)
    legacy["leg_l"] = legacy["latest_date"].apply(fmt_int)

    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)
    mids = set(master["gpp_no"])
    m_idx = master.set_index("gpp_no")

    rows = []
    for _, r in legacy.iterrows():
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

    t = pd.DataFrame(rows)

    # Classification
    dates_match = (t["mast_e"] == t["leg_e"]) & (t["mast_l"] == t["leg_l"])
    is_fabric = t["mast_auth"] == "fabric"
    is_na = (t["mast_e"] == "na") & (t["mast_l"] == "na") & (t["mast_auth"] == "na")

    part1 = t[dates_match & is_fabric].copy()
    part2 = t[
        (~dates_match)
        & is_fabric
        & (t["mast_e"] == "-1050")
        & (t["mast_l"] == "-900")
    ].copy()
    part3 = t[is_na].copy()

    unclassified = t.drop(part1.index).drop(part2.index).drop(part3.index)

    print(f"legacy Cook GPP rows:         {len(legacy)}")
    print(f"target rows (bapd + amph):    {len(t)}")
    print()
    print(f"=== Part 1 (fabric -> cook gpp, dates match): {len(part1)} ===")
    print("(sample — first 10)")
    print(part1.head(10).to_string(index=False))
    print()
    print(f"=== Part 2 (-1050/-900+fabric -> legacy dates + cook gpp): {len(part2)} ===")
    print(part2.to_string(index=False))
    print()
    print(f"=== Part 3 (na/na fills — NOT yet decided): {len(part3)} ===")
    if len(part3):
        print(part3.to_string(index=False))
    print()
    if len(unclassified):
        print(f"WARNING: {len(unclassified)} rows not classified:")
        print(unclassified.to_string(index=False))
    print()

    if not args.apply:
        print("DRY RUN — no file written. Re-run with --apply to commit.")
        return

    # Backup
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}.csv")
    shutil.copy2(MASTER, backup)
    print(f"Backup written: {backup.name}")

    p1_written = p2_written = p3_written = 0

    # Part 1: authority only
    if args.part in ("1", "all"):
        ids = set(part1["gpp_no"])
        mask = master["gpp_no"].isin(ids)
        master.loc[mask, "date_authority"] = NEW_AUTH
        p1_written = int(mask.sum())

    # Part 2: overwrite dates + authority (uniform legacy -1030/-900)
    if args.part in ("2", "all"):
        p2_map = {r["gpp_no"]: (r["leg_e"], r["leg_l"]) for _, r in part2.iterrows()}
        ids2 = set(p2_map)
        mask2 = master["gpp_no"].isin(ids2)
        master.loc[mask2, "date_earliest"] = master.loc[mask2, "gpp_no"].map(lambda g: p2_map[g][0])
        master.loc[mask2, "date_latest"]   = master.loc[mask2, "gpp_no"].map(lambda g: p2_map[g][1])
        master.loc[mask2, "date_authority"] = NEW_AUTH
        p2_written = int(mask2.sum())

    # Part 3: fill na/na with legacy dates + authority
    if args.part in ("3", "all"):
        p3_map = {r["gpp_no"]: (r["leg_e"], r["leg_l"]) for _, r in part3.iterrows()}
        ids3 = set(p3_map)
        mask3 = master["gpp_no"].isin(ids3)
        master.loc[mask3, "date_earliest"] = master.loc[mask3, "gpp_no"].map(lambda g: p3_map[g][0])
        master.loc[mask3, "date_latest"]   = master.loc[mask3, "gpp_no"].map(lambda g: p3_map[g][1])
        master.loc[mask3, "date_authority"] = NEW_AUTH
        p3_written = int(mask3.sum())

    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Part 1 updates: {p1_written} rows (authority only)")
    print(f"Part 2 updates: {p2_written} rows (dates + authority)")
    print(f"Part 3 updates: {p3_written} rows (dates + authority, na/na fills)")


if __name__ == "__main__":
    main()
