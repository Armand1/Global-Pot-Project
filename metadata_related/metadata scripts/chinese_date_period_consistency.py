#!/usr/bin/env python3
"""
Chinese date/period consistency audit.

Emits a CSV of unique (date_earliest, date_latest, period_specific) triples
across all culture_specific=='chinese' rows, with an assessment of whether
the dates are consistent with what the period_specific ontology implies.

Columns:
    1. date_earliest
    2. date_latest
    3. period_specific
    4. consistency        (exact | tight | loose | overlap | disjoint |
                           backwards | no_period | unknown_period | no_dates)
    5. comments           (e.g. ontology range, row count, notes)

Sorted by date_earliest (numeric).
"""

import sys
from pathlib import Path
import pandas as pd

# Reuse the ontology from the enrichment script
sys.path.insert(0, str(Path(__file__).parent))
from enrich_chinese_dates import resolve_period  # noqa: E402

MASTER_CSV = Path("/Users/armandleroi/Documents/Global-Pot-Project/main_data/master_metadata.csv")
OUT_CSV = Path("/Users/armandleroi/Documents/Global-Pot-Project/metadata_related/metadata scripts/chinese_date_period_consistency.csv")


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


def assess(de, dl, ps_dates):
    """Return (label, comment)."""
    e, l = parse_year(de), parse_year(dl)
    if e is None and l is None:
        return "no_dates", ""
    if e is None or l is None:
        return "no_dates", f"half-empty (e={de!r}, l={dl!r})"
    if e > l:
        return "backwards", f"date_earliest > date_latest"

    if ps_dates is None:
        return ("no_period" if ps_dates is None else "unknown_period",
                "period_specific blank or unmappable")
    oe, ol = ps_dates
    # exact
    if e == oe and l == ol:
        return "exact", f"ontology={oe}..{ol}"
    # actual fully inside ontology range -> tighter than ontology (e.g. museum gave a tighter date)
    if oe <= e and l <= ol:
        return "tight", f"ontology={oe}..{ol}; actual narrower"
    # actual fully contains ontology range -> looser
    if e <= oe and ol <= l:
        return "loose", f"ontology={oe}..{ol}; actual broader"
    # overlap but neither contains the other
    if e <= ol and oe <= l:
        return "overlap", f"ontology={oe}..{ol}; partial overlap"
    # disjoint
    return "disjoint", f"ontology={oe}..{ol}; NO overlap"


def main():
    df = pd.read_csv(MASTER_CSV, keep_default_na=False, low_memory=False)
    ch = df[df["culture_specific"] == "chinese"].copy()
    print(f"chinese rows: {len(ch):,}")

    grp = (
        ch.groupby(["date_earliest", "date_latest", "period_specific"], dropna=False)
          .size()
          .reset_index(name="n_rows")
    )
    print(f"unique (date_earliest, date_latest, period_specific) triples: {len(grp):,}")

    # Resolve period_specific to ontology dates (use resolve_period since
    # period_specific values are already canonical/normalized forms).
    ps_cache = {}
    def ps_lookup(ps):
        if ps in ps_cache:
            return ps_cache[ps]
        if not ps or ps == "na":
            ps_cache[ps] = None
            return None
        spec, e, l, ok = resolve_period(ps)
        ps_cache[ps] = (e, l) if ok else None
        return ps_cache[ps]

    labels, comments = [], []
    for _, row in grp.iterrows():
        ps = row["period_specific"]
        ont = ps_lookup(ps)
        if not ps or ps == "na":
            label = "no_period"
            comment = ""
        elif ont is None:
            label = "unknown_period"
            comment = f"period_specific={ps!r} not in ontology"
        else:
            label, comment = assess(row["date_earliest"], row["date_latest"], ont)
        # Tag row count
        n = int(row["n_rows"])
        comment = (comment + ("; " if comment else "") + f"n={n}").strip()
        labels.append(label)
        comments.append(comment)

    grp["consistency"] = labels
    grp["comments"] = comments

    # Sort by date_earliest numerically (treat empty/na as -inf for sort stability,
    # then push to the end of the file).
    grp["_sort"] = grp["date_earliest"].map(lambda v: parse_year(v))
    has = grp[grp["_sort"].notna()].sort_values("_sort", kind="stable")
    nan = grp[grp["_sort"].isna()]
    out = pd.concat([has, nan], ignore_index=True)
    out = out[["date_earliest", "date_latest", "period_specific", "consistency", "comments"]]

    out.to_csv(OUT_CSV, index=False)
    print(f"wrote {OUT_CSV} ({len(out):,} rows)")

    # Quick console summary
    print()
    print("consistency tally:")
    print(out["consistency"].value_counts().to_string())


if __name__ == "__main__":
    main()
