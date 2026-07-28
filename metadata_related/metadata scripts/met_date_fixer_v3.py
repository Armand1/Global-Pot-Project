#!/usr/bin/env python3
"""
Met Museum Date Re-scrape, Round 3 (2026-05-11)

Re-scrapes every met_* row in master_metadata.csv against the Met public API
and writes a diff CSV the user can review before any update to master.

What changed since round 2 (Apr 2026):
- The Met has corrected at least one record (met_44389) on their side. A full
  re-scrape will surface every such Met-side correction.
- This version captures the descriptive `objectDate` string in addition to
  `objectBeginDate`/`objectEndDate`, and computes a "tight" date pair by
  parsing the descriptive string. The user prefers the tight form when
  available.

What this script does NOT do:
- It does NOT write to master_metadata.csv. Output is a diff CSV (and the
  raw scrape) for review. A separate apply step comes later.

Output files (under metadata_related/origin_metadata/met_source_metadata/):
- met_scraped_dates_v3.csv : raw per-row scrape (one row per object).
- met_date_fixes_v3.log    : per-row log, mirrors round-2 format.
- met_round3_diff.csv      : rows where the new scrape disagrees with either
                             current master or round-2 values; with a
                             change_kind tag for triage.

Resumable: re-run picks up where it left off, using both the log file and
the scrape CSV to skip already-processed rows.

Usage:
    python met_date_fixer_v3.py            # full run
    python met_date_fixer_v3.py --diff-only   # skip API; rebuild diff CSV
                                              # from existing v3 scrape
    python met_date_fixer_v3.py --limit 50    # only process first 50 todo rows
"""

import argparse
import csv
import random
import re
import sys
import time
from pathlib import Path

import pandas as pd
import requests

MASTER_CSV = Path("/Users/armandleroi/Documents/Global-Pot-Project/main_data/master_metadata.csv")
MET_SRC_DIR = Path("/Users/armandleroi/Documents/Global-Pot-Project/metadata_related/origin_metadata/met_source_metadata")
ROUND2_SCRAPE = MET_SRC_DIR / "met_scraped_dates.csv"
SCRAPE_OUT = MET_SRC_DIR / "met_scraped_dates_v3.csv"
LOG_OUT = MET_SRC_DIR / "met_date_fixes_v3.log"
DIFF_OUT = MET_SRC_DIR / "met_round3_diff.csv"

MET_OBJECT_URL = "https://collectionapi.metmuseum.org/public/collection/v1/objects"

# Fields we keep from the API response (more than round 2 captured).
KEEP_FIELDS = [
    "gpp_no", "object_id", "accessionNumber",
    "objectBeginDate", "objectEndDate", "objectDate",
    "tight_begin", "tight_end",
    "culture", "period", "dynasty", "reign",
    "title", "classification", "medium",
]


# ---------------------------------------------------------------------------
# Tight-date parser
# ---------------------------------------------------------------------------

_CENT_NUM = {
    "1st": 1, "2nd": 2, "3rd": 3, "4th": 4, "5th": 5, "6th": 6, "7th": 7,
    "8th": 8, "9th": 9, "10th": 10, "11th": 11, "12th": 12, "13th": 13,
    "14th": 14, "15th": 15, "16th": 16, "17th": 17, "18th": 18, "19th": 19,
    "20th": 20, "21st": 21,
}


def parse_tight(object_date: str):
    """Extract a tight (begin, end) year pair from the descriptive objectDate
    string, or (None, None) if no clean pattern matches.

    Handled forms (case-insensitive, year/century numbers as digits):
      "ca. 2600–2300 BCE"        -> (-2600, -2300)
      "2600–2300 BCE"            -> (-2600, -2300)
      "1736–95"                  -> (1736, 1795)    (year-shorthand on RHS)
      "1736"                     -> (1736, 1736)
      "early 18th century"       -> (1700, 1733)
      "mid-18th century"         -> (1733, 1766)
      "late 18th century"        -> (1766, 1799)
      "18th century"             -> (1700, 1799)
      "18th–19th century"        -> (1700, 1899)
      "1st century BCE"          -> (-99, -1)
      "Han dynasty"              -> (None, None)    (no numeric content)
    """
    if not object_date:
        return None, None
    s = object_date.strip().lower()
    # Normalize en-dash / em-dash to '-'
    s = s.replace("–", "-").replace("—", "-").replace("–", "-").replace("—", "-")
    # BCE detection: BC, B.C, B.C., BCE, B.C.E. (word-bounded)
    bce = bool(re.search(r"\bb\.?c\.?(e\.?)?\b", s))

    # year range, e.g. "2600-2300" or "1736-1795" or "1736-95"
    m = re.search(r"(\d{1,5})\s*-\s*(\d{1,5})\b", s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        # year-shorthand: "1736-95" -> b=95 -> 1795 (use a's century/decade)
        if b < 100 and a >= 100:
            b = (a // 100) * 100 + b
            if b < a:
                b += 100
        if bce:
            a, b = -a, -b
        return min(a, b), max(a, b)

    # century range, e.g. "18th-19th century"
    m = re.search(r"(\d{1,2})(?:st|nd|rd|th)\s*-\s*(\d{1,2})(?:st|nd|rd|th)\s*century", s)
    if m:
        c1, c2 = int(m.group(1)), int(m.group(2))
        if bce:
            a, b = -(c1 * 100 - 1), -((c2 - 1) * 100 + 1)
            return min(a, b), max(a, b)
        return (c1 - 1) * 100, c2 * 100 - 1

    # century with early/mid/late qualifier
    m = re.search(r"(early|mid|mid-|late)\s*(\d{1,2})(?:st|nd|rd|th)\s*century", s)
    if m:
        q, c = m.group(1).rstrip("-"), int(m.group(2))
        if bce:
            # BCE century c: range -c*100 .. -(c-1)*100 - 1, e.g. 6th BCE = -600..-501
            start = -c * 100
            end = -((c - 1) * 100 + 1)
        else:
            start = (c - 1) * 100
            end = c * 100 - 1
        third = (end - start + 1) // 3
        if q == "early":
            return start, start + third - 1
        if q in ("mid", "mid-"):
            return start + third, start + 2 * third - 1
        # late
        return start + 2 * third, end

    # plain century, e.g. "18th century"
    m = re.search(r"(\d{1,2})(?:st|nd|rd|th)\s*century", s)
    if m:
        c = int(m.group(1))
        if bce:
            return -(c * 100 - 1), -((c - 1) * 100 + 1)
        return (c - 1) * 100, c * 100 - 1

    # single year
    m = re.search(r"\b(\d{3,4})\b", s)
    if m:
        y = int(m.group(1))
        if bce:
            y = -y
        return y, y

    return None, None


# ---------------------------------------------------------------------------
# Met API
# ---------------------------------------------------------------------------

def fetch_object(object_id):
    """GET the object endpoint with retries on rate-limit."""
    for attempt in range(3):
        try:
            r = requests.get(f"{MET_OBJECT_URL}/{object_id}", timeout=10)
            if r.status_code == 403:
                wait = (2 ** attempt) * 5 + random.uniform(1, 3)
                time.sleep(wait)
                continue
            if r.status_code == 200:
                return r.json()
            if r.status_code == 404:
                return None
            r.raise_for_status()
        except requests.RequestException:
            if attempt == 2:
                return None
            time.sleep(random.uniform(3, 6))
    return None


def normalize_year(v):
    if v in (None, "", 0, "0"):
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Resume support
# ---------------------------------------------------------------------------

def load_done(log_path, scrape_path):
    """Return set of gpp_nos already processed in this round."""
    done = set()
    if scrape_path.exists():
        with open(scrape_path, newline="") as f:
            for row in csv.DictReader(f):
                if row.get("gpp_no"):
                    done.add(row["gpp_no"])
    if log_path.exists():
        with open(log_path) as f:
            for line in f:
                for prefix in ("OK:", "FIXED:", "ERROR:", "WARNING:"):
                    if line.startswith(prefix):
                        parts = line.split()
                        if len(parts) >= 2:
                            done.add(parts[1])
                        break
    return done


# ---------------------------------------------------------------------------
# Diff builder
# ---------------------------------------------------------------------------

def build_diff():
    """Compare met_scraped_dates_v3.csv against master + round-2 scrape."""
    if not SCRAPE_OUT.exists():
        print(f"no v3 scrape yet at {SCRAPE_OUT}", file=sys.stderr)
        return 0

    v3 = pd.read_csv(SCRAPE_OUT, keep_default_na=False)
    v3 = v3.set_index("gpp_no", drop=False)

    round2 = pd.DataFrame()
    if ROUND2_SCRAPE.exists():
        round2 = pd.read_csv(ROUND2_SCRAPE, keep_default_na=False)
        round2 = round2.set_index("gpp_no", drop=False)

    master = pd.read_csv(MASTER_CSV, keep_default_na=False, low_memory=False)
    met = master[master["collection"] == "met_nyc"].set_index("gpp_no", drop=False)

    rows = []
    for gpp_no, v in v3.iterrows():
        m = met.loc[gpp_no] if gpp_no in met.index else None
        r2 = round2.loc[gpp_no] if (len(round2) and gpp_no in round2.index) else None

        new_bd = normalize_year(v.get("objectBeginDate"))
        new_ed = normalize_year(v.get("objectEndDate"))
        tight_bd = normalize_year(v.get("tight_begin"))
        tight_ed = normalize_year(v.get("tight_end"))

        master_bd = normalize_year(m["date_earliest"]) if m is not None else None
        master_ed = normalize_year(m["date_latest"]) if m is not None else None

        r2_bd = normalize_year(r2["date_earliest"]) if r2 is not None else None
        r2_ed = normalize_year(r2["date_latest"]) if r2 is not None else None

        # Categorize what changed
        flags = []
        if (new_bd, new_ed) != (r2_bd, r2_ed) and r2 is not None:
            flags.append("met_changed_since_round2")
        if (new_bd, new_ed) != (master_bd, master_ed):
            flags.append("master_differs_from_v3")
        if (tight_bd is not None and tight_ed is not None
                and (tight_bd, tight_ed) != (new_bd, new_ed)):
            flags.append("tight_narrower_than_numeric")

        if not flags:
            continue

        rows.append({
            "gpp_no": gpp_no,
            "accession": v.get("accessionNumber", ""),
            "culture": v.get("culture", ""),
            "title": v.get("title", ""),
            "master_date_earliest": master_bd, "master_date_latest": master_ed,
            "round2_date_earliest": r2_bd, "round2_date_latest": r2_ed,
            "v3_date_earliest": new_bd, "v3_date_latest": new_ed,
            "tight_date_earliest": tight_bd, "tight_date_latest": tight_ed,
            "objectDate": v.get("objectDate", ""),
            "period": v.get("period", ""),
            "change_kind": "; ".join(flags),
        })

    out = pd.DataFrame(rows)
    out.to_csv(DIFF_OUT, index=False)
    print(f"diff rows: {len(out):,}  -> {DIFF_OUT}")
    if len(out):
        print("change_kind tally:")
        print(out["change_kind"].value_counts().to_string())
    return len(out)


# ---------------------------------------------------------------------------
# Main scrape loop
# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=None,
                    help="Process at most N todo rows then stop (for testing).")
    ap.add_argument("--diff-only", action="store_true",
                    help="Skip API calls; only rebuild the diff CSV from existing v3 scrape.")
    ap.add_argument("--min-delay", type=float, default=5.0)
    ap.add_argument("--max-delay", type=float, default=10.0)
    args = ap.parse_args()

    MET_SRC_DIR.mkdir(parents=True, exist_ok=True)

    if args.diff_only:
        build_diff()
        return

    print(f"Loading master: {MASTER_CSV}")
    df = pd.read_csv(MASTER_CSV, keep_default_na=False, low_memory=False)
    met = df[df["collection"] == "met_nyc"].copy()
    print(f"  met_* rows: {len(met):,}")

    done = load_done(LOG_OUT, SCRAPE_OUT)
    print(f"  already processed (resume): {len(done):,}")

    todo = met[~met["gpp_no"].isin(done)]
    if args.limit:
        todo = todo.head(args.limit)
    print(f"  todo: {len(todo):,}")

    scrape_existed = SCRAPE_OUT.exists()
    scrape_f = open(SCRAPE_OUT, "a", newline="")
    scrape_w = csv.DictWriter(scrape_f, fieldnames=KEEP_FIELDS)
    if not scrape_existed:
        scrape_w.writeheader()

    fixed = ok = err = warn = 0

    with open(LOG_OUT, "a") as log:
        if not done:
            log.write("Met Date Fix Log v3 (2026-05-11)\n=================================\n\n")
        try:
            for i, (_, row) in enumerate(todo.iterrows(), 1):
                gpp_no = row["gpp_no"]
                if not gpp_no.startswith("met_"):
                    continue
                object_id = gpp_no[4:]
                accession = row["accession_number"]

                print(f"[{i}/{len(todo)}] {gpp_no} ({accession})")

                obj = fetch_object(object_id)
                if obj is None:
                    log.write(f"ERROR: {gpp_no} ({accession}) - object not found\n")
                    err += 1
                    time.sleep(random.uniform(args.min_delay, args.max_delay))
                    continue

                bd = normalize_year(obj.get("objectBeginDate"))
                ed = normalize_year(obj.get("objectEndDate"))
                obj_date_str = obj.get("objectDate") or ""
                tb, te = parse_tight(obj_date_str)

                if bd is None or ed is None:
                    log.write(f"WARNING: {gpp_no} ({accession}) - no numeric dates in API\n")
                    warn += 1

                scrape_w.writerow({
                    "gpp_no": gpp_no,
                    "object_id": object_id,
                    "accessionNumber": obj.get("accessionNumber", ""),
                    "objectBeginDate": "" if bd is None else bd,
                    "objectEndDate": "" if ed is None else ed,
                    "objectDate": obj_date_str,
                    "tight_begin": "" if tb is None else tb,
                    "tight_end": "" if te is None else te,
                    "culture": obj.get("culture", ""),
                    "period": obj.get("period", ""),
                    "dynasty": obj.get("dynasty", ""),
                    "reign": obj.get("reign", ""),
                    "title": obj.get("title", ""),
                    "classification": obj.get("classification", ""),
                    "medium": obj.get("medium", ""),
                })
                scrape_f.flush()

                cur_be = row["date_earliest"]
                cur_le = row["date_latest"]
                if str(bd) != cur_be or str(ed) != cur_le:
                    log.write(
                        f"FIXED: {gpp_no} ({accession}) - {cur_be},{cur_le} -> {bd},{ed}"
                        + (f"  tight=({tb},{te})" if tb is not None else "")
                        + "\n"
                    )
                    fixed += 1
                else:
                    log.write(f"OK: {gpp_no} ({accession}) - dates already match ({bd},{ed})\n")
                    ok += 1

                time.sleep(random.uniform(args.min_delay, args.max_delay))

        except KeyboardInterrupt:
            print("\nInterrupted — progress saved, safe to resume.")
        finally:
            scrape_f.close()

    print(f"\nfixed (master != API): {fixed}   ok: {ok}   error: {err}   warn: {warn}")
    print(f"scrape: {SCRAPE_OUT}")
    print(f"log:    {LOG_OUT}")

    # Always rebuild the diff CSV at the end
    print("\nBuilding diff CSV ...")
    build_diff()


if __name__ == "__main__":
    main()
