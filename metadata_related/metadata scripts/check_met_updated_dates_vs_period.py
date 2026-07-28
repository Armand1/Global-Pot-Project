#!/usr/bin/env python3
"""
Consistency check: for met_* rows updated in round-3 (chinese + greek),
verify that the new (date_earliest, date_latest) values still fit the
period_specific label.

Writes a CSV at met_source_metadata/met_round3_period_consistency.csv,
one row per updated chinese/greek met item, with a consistency label.
"""

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).parent))
from enrich_chinese_dates import resolve_period as resolve_chinese_period  # noqa: E402

DIFF = Path("/Users/armandleroi/Documents/Global-Pot-Project/metadata_related/origin_metadata/met_source_metadata/met_round3_diff.csv")
MASTER = Path("/Users/armandleroi/Documents/Global-Pot-Project/main_data/master_metadata.csv")
OUT = Path("/Users/armandleroi/Documents/Global-Pot-Project/metadata_related/origin_metadata/met_source_metadata/met_round3_period_consistency.csv")


# ----------------------------------------------------------------------------
# Greek period ontology
# ----------------------------------------------------------------------------
# Standard scholarly brackets (BCE negative). Used only for the consistency
# check; not authoritative for inference.
GREEK_PERIODS = {
    # Bronze Age (Helladic / Cycladic / Minoan stages)
    "helladic": (-3200, -1100),
    "helladic_early": (-3200, -2000),
    "helladic_middle": (-2000, -1600),
    "helladic_late": (-1600, -1100),
    "helladic_iiia1": (-1400, -1370),
    "helladic_iiia1_late": (-1400, -1370),
    "helladic_iiia2": (-1370, -1300),
    "helladic_iiia2_late": (-1370, -1300),
    "helladic_iiib": (-1300, -1200),
    "helladic_iiib_late": (-1250, -1200),
    "helladic_iiic": (-1200, -1100),
    "minoan": (-3000, -1100),
    "mycenaean": (-1600, -1100),
    # Dark Age + Geometric
    "submycenaean": (-1100, -1050),
    "protogeometric": (-1050, -900),
    "geometric": (-900, -700),
    "geometric_early": (-900, -850),
    "geometric_middle": (-850, -760),
    "geometric_late": (-760, -700),
    # Orientalizing
    "protocorinthian": (-720, -620),
    "protoattic": (-710, -610),
    "orientalizing": (-720, -600),
    # Corinthian pottery sub-periods
    "corinthian": (-620, -550),
    "corinthian_early": (-620, -590),
    "corinthian_middle": (-590, -570),
    "corinthian_late": (-570, -550),
    "corinthian_late_i": (-575, -555),
    "corinthian_transitional": (-640, -625),
    # Archaic
    "archaic": (-700, -480),
    "archaic_early": (-700, -600),
    "archaic_late": (-540, -480),
    # Classical
    "classical": (-480, -323),
    "classical_early": (-480, -450),
    "classical_high": (-450, -400),
    "classical_late": (-400, -323),
    # Hellenistic
    "hellenistic": (-323, -31),
}


def resolve_greek_period(s: str):
    """Return (spec, e, l, ok) matching the chinese-side interface.

    Handles compound spans with '; '. Unknown atoms make the whole resolution
    return ok=False.
    """
    if not s or s == "na":
        return s, None, None, False
    norm = s.strip().lower()
    parts = [p.strip() for p in norm.split(";") if p.strip()]
    atoms = []
    for p in parts:
        if p in GREEK_PERIODS:
            atoms.append((p, *GREEK_PERIODS[p]))
        else:
            return norm, None, None, False
    if not atoms:
        return norm, None, None, False
    e = min(a[1] for a in atoms)
    l = max(a[2] for a in atoms)
    spec = "; ".join(a[0] for a in atoms)
    return spec, e, l, True


# ----------------------------------------------------------------------------
# Consistency assessment
# ----------------------------------------------------------------------------

def parse_year(v):
    if v in ("", "na", "no_data", None):
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return None


def assess(de, dl, period_range):
    e, l = parse_year(de), parse_year(dl)
    if e is None or l is None:
        return "no_dates", ""
    if e > l:
        return "backwards", f"date_earliest > date_latest"
    if period_range is None:
        return "unknown_period", ""
    oe, ol = period_range
    if e == oe and l == ol:
        return "exact", f"period={oe}..{ol}"
    if oe <= e and l <= ol:
        return "tight", f"period={oe}..{ol}; actual narrower"
    if e <= oe and ol <= l:
        return "loose", f"period={oe}..{ol}; actual broader"
    if e <= ol and oe <= l:
        return "overlap", f"period={oe}..{ol}; partial overlap"
    return "disjoint", f"period={oe}..{ol}; NO overlap"


def main():
    diff = pd.read_csv(DIFF, keep_default_na=False)
    # Rows that were actually applied this round
    tight = diff[diff["change_kind"].str.contains("tight_narrower_than_numeric", regex=False)
                 & (diff["tight_date_earliest"] != "") & (diff["tight_date_latest"] != "")]
    mdf = diff[diff["change_kind"].str.contains("master_differs_from_v3", regex=False)
               & ~diff["change_kind"].str.contains("tight_narrower_than_numeric", regex=False)].copy()
    mdf = mdf[(mdf["v3_date_earliest"] != "") & (mdf["v3_date_latest"] != "")]
    mdf["span"] = mdf["v3_date_latest"].astype(float) - mdf["v3_date_earliest"].astype(float)
    v3 = mdf[~((mdf["objectDate"] == "") & (mdf["span"] > 500))]
    applied = set(tight["gpp_no"]).union(set(v3["gpp_no"]))
    print(f"updated met rows this round: {len(applied):,}")

    master = pd.read_csv(MASTER, keep_default_na=False, low_memory=False)
    upd = master[master["gpp_no"].isin(applied)].copy()
    sub = upd[upd["culture_specific"].isin(["chinese", "greek"])].copy()
    print(f"of which chinese+greek: {len(sub):,}  "
          f"(chinese={int((sub['culture_specific']=='chinese').sum())}, "
          f"greek={int((sub['culture_specific']=='greek').sum())})")

    rows = []
    for _, r in sub.iterrows():
        ps = r["period_specific"]
        if r["culture_specific"] == "chinese":
            spec, e, l, ok = resolve_chinese_period(ps)
        else:
            spec, e, l, ok = resolve_greek_period(ps)
        label, comment = assess(r["date_earliest"], r["date_latest"],
                                (e, l) if ok else None)
        rows.append({
            "gpp_no": r["gpp_no"],
            "culture_specific": r["culture_specific"],
            "period_specific": ps,
            "date_earliest": r["date_earliest"],
            "date_latest": r["date_latest"],
            "ontology_earliest": e if ok else "",
            "ontology_latest": l if ok else "",
            "consistency": label,
            "comment": comment,
        })

    out = pd.DataFrame(rows)
    out.to_csv(OUT, index=False)
    print(f"wrote {OUT} ({len(out):,} rows)")
    print()
    print("consistency tally (chinese):")
    print(out[out["culture_specific"]=="chinese"]["consistency"].value_counts().to_string())
    print()
    print("consistency tally (greek):")
    print(out[out["culture_specific"]=="greek"]["consistency"].value_counts().to_string())
    print()
    print("rows requiring attention (disjoint / overlap / backwards):")
    bad = out[out["consistency"].isin(["disjoint", "overlap", "backwards"])]
    if len(bad):
        print(bad[["gpp_no","culture_specific","period_specific","date_earliest","date_latest","ontology_earliest","ontology_latest","consistency","comment"]].head(60).to_string())
        print(f"...total bad: {len(bad)}")


if __name__ == "__main__":
    main()
