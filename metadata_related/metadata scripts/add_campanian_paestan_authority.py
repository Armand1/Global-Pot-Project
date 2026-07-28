"""
Add date_authority from legacy file:
  origin_metadata/amphora_project_metadata/Amphorae_campanian_paestan_with dates.xlsx

Scope — authority only, dates NOT touched (all target rows already have
dates in master that equal or supersede the legacy dates):

  Rule (per user, 2026-04-10):
    If master has a date and the current date_authority is the generic
    placeholder "source", and the legacy row has a specific authority
    (cva / morel XXXX), write the lowercased legacy authority.
    Leave rows whose current authority is already specific
    (e.g. "trinkl", "trinkl_pers. comm.") alone — Trinkl is more
    authoritative than the upstream typologies for this corpus.

Join: legacy `beazley_number` -> `amph_<number>`. The four "BAPD"-authority
rows 9015718..9015721 are not present in master under either prefix and
are reported but not acted on.

Row amph_1002412 has incomplete legacy dates (-500 / NaN) and master
already holds -525/-475; it is skipped.

Usage:
  python add_campanian_paestan_authority.py           # dry run (default)
  python add_campanian_paestan_authority.py --apply   # write + backup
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
    / "Amphorae_campanian_paestan_with dates.xlsx"
)

# Only overwrite master rows whose current date_authority is in this set.
OVERWRITABLE = {"source"}


def fmt_int(x):
    if pd.isna(x):
        return None
    return str(int(x))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write changes (default is dry run)")
    args = ap.parse_args()

    legacy = pd.read_excel(LEGACY)
    legacy["id"] = legacy["beazley_number"].astype(str)
    legacy["leg_e"] = legacy["date_earliest"].apply(fmt_int)
    legacy["leg_l"] = legacy["date_latest"].apply(fmt_int)
    legacy["leg_auth_lc"] = legacy["authority"].astype(str).str.lower()

    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)
    mids = set(master["gpp_no"])

    # Build target list: prefer amph_, include bapd_ too if present
    targets = []
    missing_ids = []
    for _, r in legacy.iterrows():
        hit = False
        for prefix in ("bapd_", "amph_"):
            gid = prefix + r["id"]
            if gid in mids:
                targets.append(
                    {
                        "gpp_no": gid,
                        "leg_e": r["leg_e"],
                        "leg_l": r["leg_l"],
                        "leg_auth": r["leg_auth_lc"],
                    }
                )
                hit = True
        if not hit:
            missing_ids.append(r["id"])

    t = pd.DataFrame(targets)
    m_sub = master.set_index("gpp_no").loc[t["gpp_no"]][
        ["date_earliest", "date_latest", "date_authority"]
    ].reset_index()
    merged = t.merge(m_sub, on="gpp_no", how="left")

    # Classify
    merged["legacy_incomplete"] = merged["leg_l"].isna() | merged["leg_e"].isna()
    merged["dates_match"] = (
        (~merged["legacy_incomplete"])
        & (merged["date_earliest"] == merged["leg_e"])
        & (merged["date_latest"] == merged["leg_l"])
    )
    merged["overwritable"] = merged["date_authority"].isin(OVERWRITABLE)

    # Writes: dates must match AND current authority is in OVERWRITABLE AND
    # the new authority actually differs.
    to_write = merged[
        merged["dates_match"]
        & merged["overwritable"]
        & (merged["date_authority"] != merged["leg_auth"])
    ].copy()

    # Everything else classified for reporting
    skipped_trinkl = merged[
        merged["dates_match"]
        & ~merged["overwritable"]
    ]
    skipped_incomplete = merged[merged["legacy_incomplete"]]
    skipped_mismatch = merged[
        ~merged["dates_match"] & ~merged["legacy_incomplete"]
    ]

    print(f"legacy rows:                  {len(legacy)}")
    print(f"legacy ids not in master:     {missing_ids}")
    print(f"target rows (in master):      {len(merged)}")
    print()

    print(f"Planned authority writes: {len(to_write)}")
    if len(to_write):
        print(
            to_write[
                ["gpp_no", "date_earliest", "date_latest", "date_authority", "leg_auth"]
            ]
            .rename(columns={"leg_auth": "new_authority"})
            .to_string(index=False)
        )
    print()

    print(f"Skipped — already specific authority (kept): {len(skipped_trinkl)}")
    if len(skipped_trinkl):
        print(
            skipped_trinkl[
                ["gpp_no", "date_earliest", "date_latest", "date_authority", "leg_auth"]
            ].to_string(index=False)
        )
    print()

    print(f"Skipped — legacy date incomplete: {len(skipped_incomplete)}")
    if len(skipped_incomplete):
        print(
            skipped_incomplete[
                ["gpp_no", "leg_e", "leg_l", "date_earliest", "date_latest", "date_authority"]
            ].to_string(index=False)
        )
    print()

    print(f"Skipped — dates mismatch: {len(skipped_mismatch)}")
    if len(skipped_mismatch):
        print(
            skipped_mismatch[
                ["gpp_no", "leg_e", "leg_l", "date_earliest", "date_latest", "date_authority"]
            ].to_string(index=False)
        )
    print()

    if not args.apply:
        print("DRY RUN — no file written. Re-run with --apply to commit.")
        return

    # Backup
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}.csv")
    shutil.copy2(MASTER, backup)
    print(f"Backup written: {backup.name}")

    # Apply
    write_map = dict(zip(to_write["gpp_no"], to_write["leg_auth"]))
    mask = master["gpp_no"].isin(write_map)
    master.loc[mask, "date_authority"] = master.loc[mask, "gpp_no"].map(write_map)
    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"Updated {mask.sum()} rows.")


if __name__ == "__main__":
    main()
