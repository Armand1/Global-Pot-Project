#!/usr/bin/env python3
"""
Apply per-triple actions from chinese_date_period_consistency.csv to the
master_metadata.csv.

The consistency CSV is hand-annotated with an "action" column. Recognized
actions (case-insensitive, leading/trailing whitespace stripped):

  ok / "ok (defining modern as post 1912)"
      No-op.

  fix
      backwards triple. Swap date_earliest <-> date_latest. If after the
      swap the dates are disjoint from the period_specific ontology, also
      append "check dates; periods" to period_notes (as if it were a
      disjoint row).

  tighten to be consistent with period_specific boundaries
      loose triple. Clamp dates to the ontology range of period_specific.
      Set date_authority = "period_inferred".

  fix by extending period_specific so that no overlap (but may be loose) ...
      overlap triple. Replace period_specific with the minimal sequence of
      primary-timeline periods that covers the actual (date_earliest,
      date_latest) range. Dates untouched.

  infer
      no_period triple. Fill period_specific from the dates using the same
      primary-timeline cover. Dates and date_authority untouched.

  write period as given but add (check dates; periods)
      disjoint triple. Keep period_specific. Append "check dates; periods"
      to period_notes if not already present.

Runs as dry-run by default; pass --apply to write back with a backup.
"""

import argparse
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).parent))
from enrich_chinese_dates import DYNASTIES, resolve_period  # noqa: E402

MASTER_CSV = Path("/Users/armandleroi/Documents/Global-Pot-Project/main_data/master_metadata.csv")
ACTIONS_CSV = Path("/Users/armandleroi/Documents/Global-Pot-Project/metadata_related/metadata scripts/chinese_date_period_consistency.csv")

# Redefined per user 2026-05-11: modern = 1913-onwards.
DYNASTIES["modern"] = (1913, 2026)

# Primary non-overlapping timeline used for cover()/infer().
# Boundaries are inclusive on both ends; where dynasties overlap by 1 year
# (e.g. ming/qing at 1644), the earlier dynasty owns the boundary year.
# Primary non-overlapping timeline for cover()/infer().
# Boundary years are inclusive on BOTH adjacent dynasties (transition years
# belong to both). Resolution is via the rule used in cover():
#   last_match(year)  -> latest dynasty starting at/before year (for date_earliest)
#   first_match(year) -> earliest dynasty ending at/after year  (for date_latest)
# So 1644 used as date_earliest -> qing, and 1644 as date_latest -> ming.
PRIMARY_TIMELINE = [
    ("paleolithic",                    -2_000_000,  -8_000),
    ("neolithic",                       -8_000,     -2_070),
    ("xia",                            -2_070,     -1_600),
    ("shang",                          -1_600,     -1_046),
    ("western_zhou",                   -1_046,        -771),
    ("eastern_zhou",                      -771,        -221),
    ("qin",                               -221,        -202),
    ("western_han",                       -202,           9),
    ("eastern_han",                          9,         220),
    ("three_kingdoms",                     220,         265),
    ("jin",                                265,         420),
    ("northern_and_southern_dynasties",    420,         581),
    ("sui",                                581,         618),
    ("tang",                               618,         907),
    ("five_dynasties",                     907,         960),
    ("song",                               960,       1_271),
    ("yuan",                             1_271,       1_368),
    ("ming",                             1_368,       1_644),
    ("qing",                             1_644,       1_912),
    ("republic",                         1_912,       1_949),
    ("modern",                           1_913,       2_026),
]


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


def period_for_year_first(y):
    """First period in PRIMARY_TIMELINE containing y (earliest)."""
    for name, s, e in PRIMARY_TIMELINE:
        if s <= y <= e:
            return name
    return None


def period_for_year_last(y):
    """Last period in PRIMARY_TIMELINE containing y (latest)."""
    last = None
    for name, s, e in PRIMARY_TIMELINE:
        if s <= y <= e:
            last = name
    return last


def cover(e, l):
    """Return '; '-joined primary-timeline periods covering [e, l].

    Uses the "latest start, earliest end" rule for boundary years:
      P_e = last period containing e (the latest dynasty starting <= e)
      P_l = first period containing l (the earliest dynasty ending   >= l)
    Then includes every primary period that overlaps [e, l] between them.
    """
    if e is None or l is None:
        return ""
    if e > l:
        e, l = l, e

    # Clamp to timeline span
    pe = period_for_year_last(e)
    pl = period_for_year_first(l)
    if pe is None:
        pe = PRIMARY_TIMELINE[0][0]
    if pl is None:
        pl = PRIMARY_TIMELINE[-1][0]

    names = [n for (n, _, _) in PRIMARY_TIMELINE]
    i = names.index(pe)
    j = names.index(pl)
    if j < i:
        i, j = j, i

    out = []
    for k in range(i, j + 1):
        n, s, t = PRIMARY_TIMELINE[k]
        if s <= l and t >= e:
            out.append(n)
    return "; ".join(out)


def ont_range(period_specific):
    """Look up ontology (earliest, latest) for a period_specific label.

    Returns None if unknown / blank.
    """
    if not period_specific or period_specific == "na":
        return None
    spec, e, l, ok = resolve_period(period_specific)
    return (e, l) if ok else None


def normalize_action(a):
    return (a or "").strip().lower()


def classify_action(a):
    """Map raw action string to a canonical action key."""
    n = normalize_action(a)
    if n in ("ok", "ok (defining modern as post 1912)"):
        return "ok"
    if n == "fix":
        return "fix"
    if n.startswith("fix by extending period_specific"):
        return "extend"
    if n == "infer":
        return "infer"
    if n.startswith("tighten"):
        return "tighten"
    if n.startswith("write period as given"):
        return "note"
    return "unknown"


CHECK_NOTE = "check dates; periods"


def append_period_note(existing, note=CHECK_NOTE):
    existing = (existing or "").strip()
    if not existing or existing in ("na", "no_data"):
        return note
    if note in existing:
        return existing
    return f"{existing}; {note}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true",
                    help="Write changes to master_metadata.csv (with backup). Default is dry-run.")
    args = ap.parse_args()

    print(f"Loading actions: {ACTIONS_CSV}")
    actions_df = pd.read_csv(ACTIONS_CSV, keep_default_na=False)
    actions_df["action_key"] = actions_df["action"].map(classify_action)

    unknown = actions_df[actions_df["action_key"] == "unknown"]
    if len(unknown):
        print("WARNING: unknown actions present:")
        print(unknown[["date_earliest", "date_latest", "period_specific", "action"]].to_string())

    print("action_key counts:")
    print(actions_df["action_key"].value_counts().to_string())
    print()

    # Build lookup (date_earliest, date_latest, period_specific) -> action_key
    action_map = {
        (str(r["date_earliest"]), str(r["date_latest"]), str(r["period_specific"])): r["action_key"]
        for _, r in actions_df.iterrows()
    }

    print(f"Loading master: {MASTER_CSV}")
    df = pd.read_csv(MASTER_CSV, keep_default_na=False, low_memory=False)
    if "period_notes" not in df.columns:
        df["period_notes"] = ""
    print(f"  total rows: {len(df):,}")

    ch_mask = df["culture_specific"] == "chinese"
    ch_idx = df.index[ch_mask]
    print(f"  chinese rows: {len(ch_idx):,}")

    # Pre-pass: simplify ming/qing boundary. date_latest=='1645' -> '1644'.
    n_1645 = int(((df["date_latest"] == "1645") & ch_mask).sum())
    df.loc[ch_mask & (df["date_latest"] == "1645"), "date_latest"] = "1644"
    if n_1645:
        print(f"  pre-pass: normalized date_latest 1645 -> 1644 on {n_1645} chinese rows")

    # Counters
    counts = {k: 0 for k in ["ok", "fix", "tighten", "extend", "infer", "note", "unknown", "no_match"]}
    extend_examples = []
    infer_examples = []
    tighten_examples = []
    fix_examples = []
    note_examples = []
    extend_unmappable = []

    for i in ch_idx:
        de = str(df.at[i, "date_earliest"])
        dl = str(df.at[i, "date_latest"])
        ps = str(df.at[i, "period_specific"])
        key = (de, dl, ps)
        action = action_map.get(key)
        if action is None:
            counts["no_match"] += 1
            continue
        counts[action] += 1

        if action == "ok" or action == "unknown":
            continue

        if action == "fix":
            ey, ly = parse_year(de), parse_year(dl)
            if ey is None or ly is None:
                continue
            new_e, new_l = sorted((ey, ly))
            df.at[i, "date_earliest"] = str(new_e)
            df.at[i, "date_latest"] = str(new_l)
            # Check whether swapped dates remain disjoint with period
            r = ont_range(ps)
            if r and (new_l < r[0] or new_e > r[1]):
                df.at[i, "period_notes"] = append_period_note(df.at[i, "period_notes"])
            if len(fix_examples) < 5:
                fix_examples.append((de, dl, ps, new_e, new_l, df.at[i, "period_notes"]))

        elif action == "tighten":
            r = ont_range(ps)
            if r is None:
                continue
            ey, ly = parse_year(de), parse_year(dl)
            if ey is None or ly is None:
                continue
            new_e = max(ey, r[0])
            new_l = min(ly, r[1])
            df.at[i, "date_earliest"] = str(new_e)
            df.at[i, "date_latest"] = str(new_l)
            df.at[i, "date_authority"] = "period_inferred"
            if len(tighten_examples) < 5:
                tighten_examples.append((de, dl, ps, new_e, new_l))

        elif action == "extend":
            ey, ly = parse_year(de), parse_year(dl)
            if ey is None or ly is None:
                extend_unmappable.append((de, dl, ps))
                continue
            old_ps = df.at[i, "period_specific"]
            r = ont_range(old_ps)
            if r is None:
                # Existing period_specific unmappable -> fall back to full cover
                new_ps = cover(ey, ly)
            else:
                oe, ol = r
                parts = [p.strip() for p in str(old_ps).split(";") if p.strip()]
                # Prepend periods covering [ey, oe-1] if actual starts earlier
                if ey < oe:
                    pre = cover(ey, oe - 1)
                    pre_parts = [p.strip() for p in pre.split(";") if p.strip()]
                    parts = pre_parts + parts
                # Append periods covering [ol+1, ly] if actual ends later
                if ly > ol:
                    post = cover(ol + 1, ly)
                    post_parts = [p.strip() for p in post.split(";") if p.strip()]
                    parts = parts + post_parts
                # Dedupe preserving order
                seen = set()
                deduped = []
                for p in parts:
                    if p not in seen:
                        deduped.append(p)
                        seen.add(p)
                new_ps = "; ".join(deduped)
            if not new_ps:
                extend_unmappable.append((de, dl, ps))
                continue
            df.at[i, "period_specific"] = new_ps
            if len(extend_examples) < 10:
                extend_examples.append((de, dl, old_ps, new_ps))

        elif action == "infer":
            ey, ly = parse_year(de), parse_year(dl)
            if ey is None or ly is None:
                continue
            new_ps = cover(ey, ly)
            if not new_ps:
                continue
            df.at[i, "period_specific"] = new_ps
            if len(infer_examples) < 8:
                infer_examples.append((de, dl, new_ps))

        elif action == "note":
            df.at[i, "period_notes"] = append_period_note(df.at[i, "period_notes"])
            if len(note_examples) < 5:
                note_examples.append((de, dl, ps, df.at[i, "period_notes"]))

    print("rows touched by action:")
    for k, v in counts.items():
        print(f"  {k:12}  {v:6d}")

    print("\n--- fix samples (de_old, dl_old, period_specific, de_new, dl_new, period_notes) ---")
    for ex in fix_examples:
        print(" ", ex)
    print("\n--- tighten samples (de_old, dl_old, period_specific, de_new, dl_new) ---")
    for ex in tighten_examples:
        print(" ", ex)
    print("\n--- extend samples (de, dl, old_ps -> new_ps) ---")
    for ex in extend_examples:
        print(" ", ex)
    print("\n--- infer samples (de, dl -> new_ps) ---")
    for ex in infer_examples:
        print(" ", ex)
    print("\n--- note samples (de, dl, ps, notes) ---")
    for ex in note_examples:
        print(" ", ex)

    if extend_unmappable:
        print(f"\nextend/infer rows we could not cover ({len(extend_unmappable)}):")
        for ex in extend_unmappable[:10]:
            print(" ", ex)

    if not args.apply:
        print("\n[dry-run] no changes written. Re-run with --apply.")
        return

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER_CSV.with_name(f"master_metadata_backup_before_consistency_actions_{ts}.csv")
    print(f"\nbacking up to {backup}")
    backup.write_bytes(MASTER_CSV.read_bytes())
    print(f"writing {MASTER_CSV}")
    df.to_csv(MASTER_CSV, index=False)
    print("done.")


if __name__ == "__main__":
    main()
