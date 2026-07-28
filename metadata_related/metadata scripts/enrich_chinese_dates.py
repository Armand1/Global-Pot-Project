#!/usr/bin/env python3
"""
Chinese Dynastic Dates Enrichment

For rows with culture_specific=='chinese', map the `period` column to a
canonical period_specific label and (where dates are missing) to
(date_earliest, date_latest) via a dynastic/reign ontology.

Update rules:
- period_specific is filled for every chinese row whose `period` maps to the
  ontology, regardless of date state. Existing non-empty period_specific is
  left alone (any mismatch is reported, not silently overwritten).
- date_earliest / date_latest are filled only when the existing value is in
  {'', 'na', 'no_data'} AND `period` maps. Non-empty dates are NEVER touched.
- When dates are filled, date_authority is set to 'period_inferred'.

period_specific labels:
- Finest available: reign if present, else dynasty, else normalized compound
  span as-is.

Spans (e.g. 'ming; qing'):
- date_earliest = min over components, date_latest = max over components.
- period_specific = the normalized compound string.

Usage:
    python enrich_chinese_dates.py            # dry-run -> preview CSV
    python enrich_chinese_dates.py --apply    # write back to master_metadata.csv with timestamped backup
"""

import argparse
import re
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

MASTER_CSV = Path("/Users/armandleroi/Documents/Global-Pot-Project/main_data/master_metadata.csv")
PREVIEW_CSV = Path("/Users/armandleroi/Documents/Global-Pot-Project/metadata_related/metadata scripts/enrich_chinese_dates_preview.csv")
UNMAPPED_CSV = Path("/Users/armandleroi/Documents/Global-Pot-Project/metadata_related/metadata scripts/enrich_chinese_dates_unmapped.csv")


# ----------------------------------------------------------------------------
# Ontology
# ----------------------------------------------------------------------------
# (earliest, latest) in CE; BCE negative. Standard scholarly ranges.

DYNASTIES = {
    "paleolithic": (-2_000_000, -10_000),
    "neolithic": (-8000, -1500),
    "xia": (-2070, -1600),
    "shang": (-1600, -1046),
    "western_zhou": (-1046, -771),
    "eastern_zhou": (-770, -256),
    "spring_autumn_period": (-770, -476),
    "warring_states": (-475, -221),
    "qin": (-221, -206),
    "han": (-202, 220),
    "western_han": (-202, 9),
    "eastern_han": (25, 220),
    "three_kingdoms": (220, 280),
    "jin": (265, 420),                 # Sima Jin (two_jin / 晉)
    "two_jin": (265, 420),
    "western_jin": (265, 316),
    "eastern_jin": (317, 420),
    "northern_and_southern_dynasties": (386, 589),
    "northern_southern_dynasties": (386, 589),
    "southern_dynasties": (420, 589),
    "northern_qi": (550, 577),
    "six_dynasties": (222, 589),
    "sui": (581, 618),
    "tang": (618, 907),
    "five_dynasties": (907, 960),
    "liao": (916, 1125),
    "northern_song": (960, 1127),
    "southern_song": (1127, 1279),
    "song": (960, 1279),
    "jurchen_jin": (1115, 1234),       # Jurchen Jin (金) - distinct from Sima Jin
    "yuan": (1271, 1368),
    "ming": (1368, 1644),
    "qing": (1644, 1912),
    "republic": (1912, 1949),
    "modern": (1913, 2026),            # post-Qing (revised 2026-05-11)
    "post_1945": (1945, 2026),
}

# Coarse sub-periods of a dynasty (approximate)
DYNASTIES.update({
    "early_ming": (1368, 1450),
    "middle_ming": (1450, 1550),
    "late_ming": (1550, 1644),
    "late_qing": (1850, 1912),
    "late_tang": (820, 907),
    "early_qing": (1644, 1722),         # ~Shunzhi + Kangxi
    "late_yuan": (1300, 1368),
    "early_northern_song": (960, 1022), # to Zhenzong
})

# Ming reigns
MING_REIGNS = {
    "hongwu":    (1368, 1398),
    "jianwen":   (1399, 1402),
    "yongle":    (1403, 1424),
    "hongxi":    (1425, 1425),
    "xuande":    (1426, 1435),
    "zhengtong": (1436, 1449),
    "jingtai":   (1450, 1457),
    "tianshun":  (1457, 1464),
    "chenghua":  (1465, 1487),
    "hongzhi":   (1488, 1505),
    "zhengde":   (1506, 1521),
    "jiajing":   (1522, 1566),
    "longqing":  (1567, 1572),
    "wanli":     (1573, 1620),
    "taichang":  (1620, 1620),
    "tianqi":    (1621, 1627),
    "chongzhen": (1628, 1644),
}

# Qing reigns
QING_REIGNS = {
    "shunzhi":   (1644, 1661),
    "kangxi":    (1662, 1722),
    "yongzheng": (1723, 1735),
    "qianlong":  (1736, 1795),
    "jiaqing":   (1796, 1820),
    "daoguang":  (1821, 1850),
    "xianfeng":  (1851, 1861),
    "tongzhi":   (1862, 1874),
    "guangxu":   (1875, 1908),
    "xuantong":  (1909, 1911),
}

# Misc reigns (rarely attested in this corpus)
TANG_REIGNS = {
    "zhenguan":  (627, 649),
    "qianfeng":  (666, 668),
}
SUI_REIGNS = {
    "daye":      (605, 617),
}
LIAO_REIGNS = {
    "kaitai":    (1012, 1021),
    "tianqing":  (1111, 1120),
}
JURCHEN_JIN_REIGNS = {
    "zhenglong": (1156, 1161),
}

REIGN_TABLES = {
    "ming": MING_REIGNS,
    "qing": QING_REIGNS,
    "tang": TANG_REIGNS,
    "sui":  SUI_REIGNS,
    "liao": LIAO_REIGNS,
    "jurchen_jin": JURCHEN_JIN_REIGNS,
}


# ----------------------------------------------------------------------------
# Normalization of raw `period` strings
# ----------------------------------------------------------------------------

# Explicit aliases for variant spellings / typos / compound reigns that aren't
# trivially split by '_' or '; '. Map raw input -> canonical normalized form.
RAW_ALIASES = {
    "southern-song": "southern_song",
    "song-yuan": "song; yuan",
    "yuan-ming": "yuan; ming",
    "five_dynasties;_song": "five_dynasties; song",
    "northern_qi;_sui": "northern_qi; sui",
    "liao dynasty": "liao",
    "han; six dynasties": "han; six_dynasties",
    "qing; art nouveau": "qing",
    "qing; modern": "qing; modern",
    "qing_republic": "qing; republic",
    # Compound-reign tokens that lack the second '_' separator
    "ming_jingtaitianshun": "ming_jingtai; ming_tianshun",
    "ming_tianqichongzhen": "ming_tianqi; ming_chongzhen",
    "ming_yonglexuande": "ming_yongle; ming_xuande",
    "ming_yongle_xuande": "ming_yongle; ming_xuande",
    "ming_zhengtong_jingtai": "ming_zhengtong; ming_jingtai",
    "ming_zhengtong; jingtai": "ming_zhengtong; ming_jingtai",
    "ming_jingtai_hongzhi": "ming_jingtai; ming_hongzhi",
    "ming_hongzhi_zhengde": "ming_hongzhi; ming_zhengde",
    "ming_jiajing_wanli": "ming_jiajing; ming_wanli",
    "qing_kangxi_quialong": "qing_kangxi; qing_qianlong",   # typo: qianlong
    "qing_qianlong_daoguang": "qing_qianlong; qing_daoguang",
    "qing_qianlong_guangxu": "qing_qianlong; qing_guangxu",
    # Bare-reign tokens (no dynasty prefix in source)
    "qianlong": "qing_qianlong",
    # Cross-reference junk
    "yuan; cizhou": "yuan",  # cizhou is a kiln, not a period
}


def normalize_raw(s: str) -> str:
    """Collapse whitespace, lowercase, fix common punctuation glitches."""
    if s is None:
        return ""
    s = str(s).strip().lower()
    # Collapse internal whitespace
    s = re.sub(r"\s+", " ", s)
    # Normalize separators: ' ; ', '; ', ' ;', ';_' -> '; '
    s = re.sub(r"\s*;[\s_]*", "; ", s)
    return s


def lookup_atom(token: str):
    """Look up a single (non-span) normalized token.

    Returns (period_specific_label, earliest, latest) or None if unknown.
    """
    if not token:
        return None

    # Direct dynasty/sub-period hit
    if token in DYNASTIES:
        e, l = DYNASTIES[token]
        return token, e, l

    # Dynasty_reign pattern, e.g. 'ming_xuande', 'qing_qianlong'
    if "_" in token:
        head, _, tail = token.partition("_")
        reigns = REIGN_TABLES.get(head)
        if reigns and tail in reigns:
            e, l = reigns[tail]
            return token, e, l
        # 'jurchen_jin_zhenglong'
        if head == "jurchen" and tail.startswith("jin_"):
            reign = tail.split("_", 1)[1]
            if reign in JURCHEN_JIN_REIGNS:
                e, l = JURCHEN_JIN_REIGNS[reign]
                return f"jurchen_jin_{reign}", e, l
        # Two-word dynasty key like 'jurchen_jin'
        if token in DYNASTIES:
            e, l = DYNASTIES[token]
            return token, e, l

    return None


def resolve_period(raw: str):
    """Resolve a raw `period` value to (period_specific, earliest, latest, ok)."""
    norm = normalize_raw(raw)
    if norm in ("", "na", "no_data"):
        return "", None, None, False

    # Apply explicit alias if present
    if norm in RAW_ALIASES:
        norm = RAW_ALIASES[norm]

    # Span -> split on '; '
    if "; " in norm:
        parts = [p.strip() for p in norm.split(";") if p.strip()]
        # Some part may itself need alias resolution
        parts = [RAW_ALIASES.get(p, p) for p in parts]
        # Each part may itself be a span (rare nested) — handle one level
        flat = []
        for p in parts:
            if "; " in p:
                flat.extend(q.strip() for q in p.split(";") if q.strip())
            else:
                flat.append(p)
        # Context: bare 'jin' alongside song/yuan/liao/ming/jurchen is Jurchen Jin
        _LATE_NEIGHBOURS = {"song", "northern_song", "southern_song", "yuan", "liao", "ming", "jurchen_jin"}
        if "jin" in flat and any(p in _LATE_NEIGHBOURS for p in flat):
            flat = ["jurchen_jin" if p == "jin" else p for p in flat]
        atoms = [lookup_atom(p) for p in flat]
        if any(a is None for a in atoms):
            return norm, None, None, False
        e = min(a[1] for a in atoms)
        l = max(a[2] for a in atoms)
        spec = "; ".join(a[0] for a in atoms)
        return spec, e, l, True

    atom = lookup_atom(norm)
    if atom is None:
        return norm, None, None, False
    spec, e, l = atom
    return spec, e, l, True


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true",
                    help="Write changes to master_metadata.csv (with backup). Default is dry-run preview.")
    args = ap.parse_args()

    print(f"Loading {MASTER_CSV} ...")
    df = pd.read_csv(MASTER_CSV, keep_default_na=False, low_memory=False)
    print(f"  total rows: {len(df):,}")

    ch_mask = df["culture_specific"] == "chinese"
    print(f"  chinese rows: {ch_mask.sum():,}")

    MISSING = {"", "na", "no_data"}
    missing_date_mask = ch_mask & (
        df["date_earliest"].isin(MISSING) | df["date_latest"].isin(MISSING)
    )
    print(f"  chinese rows with missing dates (candidates for date inference): {missing_date_mask.sum():,}")

    # Resolve every unique period value once (perf + reporting)
    unique_periods = df.loc[ch_mask, "period"].unique()
    print(f"  unique period values across all chinese rows: {len(unique_periods)}")

    resolution = {}
    for p in unique_periods:
        resolution[p] = resolve_period(p)

    # Apply
    new_date_earliest = df["date_earliest"].copy()
    new_date_latest = df["date_latest"].copy()
    new_period_specific = df["period_specific"].copy()
    new_date_authority = df["date_authority"].copy()

    idx_chinese = df.index[ch_mask]
    period_specific_filled = 0
    period_specific_conflicts = 0
    conflict_rows = []
    dates_filled = 0
    unresolved_periods = {}

    for i in idx_chinese:
        raw = df.at[i, "period"]
        spec, e, l, ok = resolution[raw]

        if ok:
            existing_ps = df.at[i, "period_specific"]
            if existing_ps in ("", "na"):
                new_period_specific.at[i] = spec
                period_specific_filled += 1
            elif existing_ps != spec:
                period_specific_conflicts += 1
                conflict_rows.append((i, existing_ps, spec))
            # else: identical -> no-op

            # Date inference only if dates currently missing
            cur_e = df.at[i, "date_earliest"]
            cur_l = df.at[i, "date_latest"]
            if cur_e in MISSING or cur_l in MISSING:
                new_date_earliest.at[i] = str(e)
                new_date_latest.at[i] = str(l)
                new_date_authority.at[i] = "period_inferred"
                dates_filled += 1
        else:
            unresolved_periods[raw] = unresolved_periods.get(raw, 0) + 1

    print()
    print(f"period_specific filled: {period_specific_filled:,}")
    print(f"period_specific conflicts (existing value disagrees, NOT overwritten): {period_specific_conflicts:,}")
    print(f"dates filled (date_authority -> period_inferred): {dates_filled:,}")
    if unresolved_periods:
        print(f"unresolved period values: {sum(unresolved_periods.values()):,} rows")
        for p, n in sorted(unresolved_periods.items(), key=lambda x: -x[1]):
            print(f"  {n:6d}  {p!r}")

    # Build before/after preview
    changed_mask = (
        (df["date_earliest"] != new_date_earliest)
        | (df["date_latest"] != new_date_latest)
        | (df["period_specific"] != new_period_specific)
        | (df["date_authority"] != new_date_authority)
    )
    changed_mask &= ch_mask
    print(f"\nrows with any change: {changed_mask.sum():,}")

    preview = df.loc[changed_mask, [
        "gpp_no", "culture_specific", "period",
        "date_earliest", "date_latest", "period_specific", "date_authority",
    ]].copy()
    preview["new_date_earliest"] = new_date_earliest.loc[changed_mask].values
    preview["new_date_latest"] = new_date_latest.loc[changed_mask].values
    preview["new_period_specific"] = new_period_specific.loc[changed_mask].values
    preview["new_date_authority"] = new_date_authority.loc[changed_mask].values

    PREVIEW_CSV.parent.mkdir(parents=True, exist_ok=True)
    preview.to_csv(PREVIEW_CSV, index=False)
    print(f"preview written: {PREVIEW_CSV} ({len(preview):,} rows)")

    if unresolved_periods:
        pd.DataFrame(
            [{"period": p, "n_rows": n} for p, n in sorted(unresolved_periods.items(), key=lambda x: -x[1])]
        ).to_csv(UNMAPPED_CSV, index=False)
        print(f"unmapped report: {UNMAPPED_CSV}")

    # Conflicts CSV
    if conflict_rows:
        conf_df = df.loc[[i for i, _, _ in conflict_rows], [
            "gpp_no", "culture_specific", "period",
            "period_specific", "date_earliest", "date_latest", "date_authority",
        ]].copy()
        conf_df["proposed_period_specific"] = [s for _, _, s in conflict_rows]
        conf_path = PREVIEW_CSV.with_name("enrich_chinese_dates_period_specific_conflicts.csv")
        conf_df.to_csv(conf_path, index=False)
        print(f"period_specific conflicts report: {conf_path}")

    # Per-period resolution summary
    print("\nresolution table (all chinese periods):")
    rows = []
    for p in unique_periods:
        spec, e, l, ok = resolution[p]
        n = int((df.loc[ch_mask, "period"] == p).sum())
        rows.append((n, p, spec, e, l, ok))
    rows.sort(key=lambda r: -r[0])
    print(f"  {'n':>6}  {'raw period':40}  {'-> period_specific':40}  {'earliest':>10}  {'latest':>8}")
    for n, p, spec, e, l, ok in rows:
        marker = "" if ok else "  [UNMAPPED]"
        print(f"  {n:6d}  {p!r:40}  {spec!r:40}  {str(e):>10}  {str(l):>8}{marker}")

    if not args.apply:
        print("\n[dry-run] no changes written to master_metadata.csv.")
        print("Re-run with --apply to commit.")
        return

    # Apply: backup + write
    df["date_earliest"] = new_date_earliest
    df["date_latest"] = new_date_latest
    df["period_specific"] = new_period_specific
    df["date_authority"] = new_date_authority

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER_CSV.with_name(f"master_metadata_backup_before_chinese_dates_{ts}.csv")
    print(f"\nbacking up to {backup}")
    # Re-read raw bytes to avoid any pandas-induced reformatting in the backup
    backup.write_bytes(MASTER_CSV.read_bytes())

    print(f"writing {MASTER_CSV}")
    df.to_csv(MASTER_CSV, index=False)
    print("done.")


if __name__ == "__main__":
    main()
