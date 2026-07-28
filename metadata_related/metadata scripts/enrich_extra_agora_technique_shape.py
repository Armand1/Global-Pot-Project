"""
Fill technique and shape_specific gaps in master for the Extra Agora
matched rows, using values from:
  origin_metadata/athenian_agora_metadata/Extra Agora.xlsx

Scope — only rows where master currently has `"na"` (the placeholder).
Nothing with a real existing value is overwritten.

## Technique fills
Source `technique` values are normalized to match master's existing
style (e.g. `black_painted` -> `black-painted`, `hadra` -> `hadra-ware`).
For values not already in master's vocabulary we keep them plain
(`plainware`, `protoattic`).

Expected writes (per the pre-check):
  plainware      60
  protoattic      3
  black-painted   1

## Shape_specific fills
Source encodes sub-type in the main `shape` field (e.g.
`amphora_pseudo-cypriot`). Where master has `shape_specific == "na"`,
lift the sub-type in.

Expected writes:
  pseudo-cypriot  2   (from amphora_pseudo-cypriot)

Note: source row `unguenterium` (3 rows) is a typo — master's spelling
`unguentarium` is correct. Not touching master; fix in source when
convenient.

Usage:
  python enrich_extra_agora_technique_shape.py           # dry run
  python enrich_extra_agora_technique_shape.py --apply   # write + backup
"""
import argparse
import shutil
import sys
from datetime import datetime
from pathlib import Path
import pandas as pd

REPO = Path(__file__).resolve().parents[2]
MASTER = REPO / "main_data" / "master_metadata.csv"
LEGACY = (
    REPO
    / "metadata_related"
    / "origin_metadata"
    / "athenian_agora_metadata"
    / "Extra Agora.xlsx"
)

PLACEHOLDER = "na"

# Map raw source technique -> value as it should land in master.
# Keys are lowercased, whitespace-stripped source values.
TECHNIQUE_MAP = {
    "banded ware":              "banded-ware",
    "black_painted":            "black-painted",
    "black_painted_west slope": "black-painted_west-slope",
    "geometric":                "geometric",
    "hadra":                    "hadra-ware",
    "plainware":                "plainware",
    "protoattic":               "protoattic",
}

# Map source shape -> (shape_general, shape_specific_fill_if_na)
# Only shapes that carry a sub-type need shape_specific fills.
SHAPE_SPECIFIC_MAP = {
    "amphora_pseudo-cypriot": "pseudo-cypriot",
    "amphora_storage":        "storage",
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true",
                    help="write changes (default is dry run)")
    args = ap.parse_args()

    # --- Load legacy ---
    legacy = pd.read_excel(LEGACY)
    legacy["gpp_no"] = ("amph_" + legacy["id"].astype(str)).str.lower()
    legacy["src_technique"] = legacy["technique"].astype(str).str.strip()
    legacy["src_shape"] = legacy["shape"].astype(str).str.strip()

    # --- Load master ---
    master = pd.read_csv(MASTER, keep_default_na=False, dtype=str)
    pre_shape = master.shape
    master_lookup = master[["gpp_no", "technique", "shape_general", "shape_specific"]].rename(
        columns={
            "technique": "mast_tech",
            "shape_general": "mast_sg",
            "shape_specific": "mast_ss",
        }
    )

    merged = legacy.merge(master_lookup, on="gpp_no", how="inner")
    print(f"matched rows: {len(merged)}")
    print()

    # ---------- TECHNIQUE ----------
    # Candidate writes: only where master is the placeholder.
    tech = merged[merged["mast_tech"] == PLACEHOLDER].copy()
    unknown_src = tech[~tech["src_technique"].isin(TECHNIQUE_MAP)]
    if len(unknown_src):
        print("ABORT: unknown source technique value(s) found (add to TECHNIQUE_MAP):")
        print(unknown_src[["gpp_no", "src_technique"]].to_string(index=False))
        sys.exit(1)
    tech["new_tech"] = tech["src_technique"].map(TECHNIQUE_MAP)

    print(f"=== technique fills ({len(tech)}) ===")
    print(tech["new_tech"].value_counts().to_string())
    print()

    # ---------- SHAPE_SPECIFIC ----------
    # Candidate writes: master shape_specific == 'na' AND source shape carries a sub-type.
    ss_candidates = merged[merged["src_shape"].isin(SHAPE_SPECIFIC_MAP)].copy()
    ss = ss_candidates[ss_candidates["mast_ss"] == PLACEHOLDER].copy()
    ss["new_ss"] = ss["src_shape"].map(SHAPE_SPECIFIC_MAP)
    ss_skipped = ss_candidates[ss_candidates["mast_ss"] != PLACEHOLDER]

    print(f"=== shape_specific fills ({len(ss)}) ===")
    if len(ss):
        print(ss[["gpp_no", "src_shape", "mast_ss", "new_ss"]].to_string(index=False))
    if len(ss_skipped):
        print(f"\nshape_specific skipped ({len(ss_skipped)} already populated):")
        print(ss_skipped[["gpp_no", "src_shape", "mast_ss"]].to_string(index=False))
    print()

    if not args.apply:
        print("DRY RUN — no file written. Re-run with --apply to commit.")
        return

    # --- Backup ---
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = MASTER.with_name(f"master_metadata.backup_{ts}_extraAgoraTechShape.csv")
    shutil.copy2(MASTER, backup)
    print(f"Backup written: {backup.name}")

    # --- Apply technique ---
    tech_map = dict(zip(tech["gpp_no"], tech["new_tech"]))
    mask_t = master["gpp_no"].isin(tech_map)
    master.loc[mask_t, "technique"] = master.loc[mask_t, "gpp_no"].map(tech_map)

    # --- Apply shape_specific ---
    ss_map = dict(zip(ss["gpp_no"], ss["new_ss"]))
    mask_s = master["gpp_no"].isin(ss_map)
    master.loc[mask_s, "shape_specific"] = master.loc[mask_s, "gpp_no"].map(ss_map)

    assert master.shape == pre_shape, (
        f"row/col count changed: {pre_shape} -> {master.shape}"
    )

    master.to_csv(MASTER, index=False)
    print(f"Wrote {MASTER}")
    print(f"technique rows updated:      {mask_t.sum()}")
    print(f"shape_specific rows updated: {mask_s.sum()}")


if __name__ == "__main__":
    main()
