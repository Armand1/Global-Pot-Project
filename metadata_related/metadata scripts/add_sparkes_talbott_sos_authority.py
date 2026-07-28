"""
Add date_authority (and fill one missing date) from legacy file:
  origin_metadata/amphora_project_metadata/Sparkes_and_Talbott_and SOS metadata_170322.xlsx

This file is essentially a big authority upgrade: master already holds
the dates for 68 of 70 legacy rows, stamped with the generic `source`
placeholder. Join: legacy `id` (e.g. ST1, SO5) -> `amph_<id.lower()>`.

Actions:

  1. 67 rows where dates already match legacy AND master authority is
     `source`: overwrite authority with the lowercased legacy citation.

  2. 1 row `amph_st1479` where master is na/na/na and legacy has
     -460/-440 + "Sparkes & Talbott 1970": fill dates + authority.

  3. Skipped: `amph_so5` (Pratt 2015, no legacy dates).
  4. Skipped: `ST23` (Sparkes & Talbott, not in master).

Authority lowercasing:
  "Sparkes & Talbott 1970" -> "sparkes and talbott 1970"
  "Johnston & Jones 1978"  -> "johnston and jones 1978"
  "Pratt 2015"             -> "pratt 2015"
  "Penn Museum"            -> "penn museum"

Usage:
  python add_sparkes_talbott_sos_authority.py           # dry run
  python add_sparkes_talbott_sos_authority.py --apply   # write + backup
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
    / "Sparkes_and_Talbott_and SOS metadata_170322.xlsx"
)


def fmt_int(x):
    if pd.isna(x):
        return None
    return str(int(x))


def normalise_authority(s: str) -> str:
    # Lowercase, replace "&" with "and", collapse whitespace.
    return " ".join(s.lower().replace("&", "and").split())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write changes (default is dry run)")
    args = ap.parse_args()

    legacy = pd.read_excel(LEGACY)
    legacy["id"] = legacy["id"].astype(str)
    legacy["gpp_no"] = "amph_" + legacy["id"].str.lower()
    legacy["leg_e"] = legacy["earliest_date"].apply(fmt_int)
    legacy["leg_l"] = legacy["latest_date"].apply(fmt_int)
    legacy["leg_auth_norm"] = legacy["authority"].astype(str).apply(normalise_authority)

    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)
    mids = set(master["gpp_no"])

    missing = legacy[~legacy["gpp_no"].isin(mids)]
    matched = legacy[legacy["gpp_no"].isin(mids)].copy()

    m_sub = master.set_index("gpp_no").loc[matched["gpp_no"]][
        ["date_earliest", "date_latest", "date_authority"]
    ].reset_index()
    t = matched[["gpp_no", "leg_e", "leg_l", "leg_auth_norm", "authority"]].merge(
        m_sub, on="gpp_no", how="left"
    )

    t["legacy_has_dates"] = t["leg_e"].notna() & t["leg_l"].notna()
    t["dates_match"] = (
        t["legacy_has_dates"]
        & (t["date_earliest"] == t["leg_e"])
        & (t["date_latest"] == t["leg_l"])
    )
    t["master_has_dates"] = (t["date_earliest"] != "na") & (t["date_latest"] != "na")

    # Action 1: dates match, master auth is 'source' (or any non-specific) -> auth only
    # Only overwrite 'source' per convention.
    auth_only = t[
        t["dates_match"]
        & (t["date_authority"] == "source")
        & (t["date_authority"] != t["leg_auth_norm"])
    ].copy()

    # Action 2: master na/na/na + legacy has dates -> fill both
    fill = t[
        t["legacy_has_dates"]
        & ~t["master_has_dates"]
        & (t["date_authority"] == "na")
    ].copy()

    # Rows skipped for transparency
    skipped = t.drop(auth_only.index).drop(fill.index)

    print(f"legacy rows:                 {len(legacy)}")
    print(f"not in master:               {list(missing['id'])}")
    print(f"target rows in master:       {len(t)}")
    print()
    print(f"=== Action 1 — source -> specific authority (dates match): {len(auth_only)} ===")
    print(auth_only[["gpp_no", "date_earliest", "date_latest",
                     "date_authority", "leg_auth_norm"]].to_string(index=False))
    print()
    print(f"=== Action 2 — na/na fills: {len(fill)} ===")
    print(fill[["gpp_no", "leg_e", "leg_l", "leg_auth_norm",
                "date_earliest", "date_latest", "date_authority"]].to_string(index=False))
    print()
    print(f"=== Skipped: {len(skipped)} ===")
    print(skipped[["gpp_no", "leg_e", "leg_l", "leg_auth_norm",
                   "date_earliest", "date_latest", "date_authority"]].to_string(index=False))
    print()

    if not args.apply:
        print("DRY RUN — no file written. Re-run with --apply to commit.")
        return

    # Backup
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}.csv")
    shutil.copy2(MASTER, backup)
    print(f"Backup written: {backup.name}")

    # Action 1: authority only
    a1_map = dict(zip(auth_only["gpp_no"], auth_only["leg_auth_norm"]))
    mask1 = master["gpp_no"].isin(a1_map)
    master.loc[mask1, "date_authority"] = master.loc[mask1, "gpp_no"].map(a1_map)

    # Action 2: dates + authority
    a2_dates = {r["gpp_no"]: (r["leg_e"], r["leg_l"]) for _, r in fill.iterrows()}
    a2_auth = dict(zip(fill["gpp_no"], fill["leg_auth_norm"]))
    mask2 = master["gpp_no"].isin(a2_dates)
    master.loc[mask2, "date_earliest"] = master.loc[mask2, "gpp_no"].map(lambda g: a2_dates[g][0])
    master.loc[mask2, "date_latest"]   = master.loc[mask2, "gpp_no"].map(lambda g: a2_dates[g][1])
    master.loc[mask2, "date_authority"] = master.loc[mask2, "gpp_no"].map(a2_auth)

    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Action 1 updates: {mask1.sum()} rows (authority only)")
    print(f"Action 2 updates: {mask2.sum()} rows (dates + authority)")


if __name__ == "__main__":
    main()
