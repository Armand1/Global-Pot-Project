"""
square_up_amph_bapd_pairs.py

For the 4,023 matched amph_/bapd_ duplicate pairs in master_metadata.csv:
  - culture_specific: determined authoritatively from external BAPD fabric
  - all other fields: prefer non-na value; on conflict, prefer bapd_ row
  - writes updated CSV to master_metadata_squared.csv
  - writes a diff report to square_up_report.csv
"""

import csv
import os

MASTER = "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata.csv"
BAPD_EXT = "/Users/armandleroi/Documents/Global-Pot-Project/data/additional_data/BAPD_140323.csv"
OUT_CSV = "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata.csv"
REPORT = "/Users/armandleroi/Documents/Global-Pot-Project/data/square_up_report.csv"

# ---------------------------------------------------------------------------
# Fabric → culture_specific mapping (from external BAPD)
# ---------------------------------------------------------------------------
FABRIC_TO_CULTURE = {
    # Greek
    "ATHENIAN":                  "greek",
    "ATHENIAN GEOMETRIC":        "greek",
    "ATHENIAN PROTOGEOMETRIC":   "greek",
    "ATHENIAN SUBMYCENAEAN":     "greek",
    "ATHENIAN HELLENISTIC":      "greek",
    "ATHENIAN, WEST SLOPE":      "greek",
    "ATHENIAN (?)":              "greek",
    "PROTOATTIC":                "greek",
    "CORINTHIAN":                "greek",
    "CORINTHIAN GEOMETRIC":      "greek",
    "PROTOCORINTHIAN":           "greek",
    "BOEOTIAN":                  "greek",
    "BOEOTIAN GEOMETRIC":        "greek",
    "BOEOTIAN ORIENTALISING":    "greek",
    "EUBOEAN":                   "greek",
    "EUBOEAN GEOMETRIC":         "greek",
    "LACONIAN":                  "greek",
    "THERAN":                    "greek",
    "CYCLADIC":                  "greek",
    "CYCLADIC PROTOGEOMETRIC":   "greek",
    "MEGARIAN":                  "greek",
    "HELLADIC":                  "greek",
    "MYCENEAN":                  "greek",
    "AEGINETAN, BRONZE AGE":     "greek",
    # East Greek
    "EAST GREEK":                "greek_east",
    "EAST GREEK, FIKELLURA":     "greek_east",
    "EAST GREEK, CLAZOMENIAN":   "greek_east",
    "EAST GREEK, SAMIAN":        "greek_east",
    "EAST GREEK GEOMETRIC":      "greek_east",
    "IONIAN":                    "greek_east",
    # Italiote Greek (South Italian)
    "SOUTH ITALIAN":             "italiote_greek",
    "SOUTH ITALIAN, APULIAN":    "italiote_greek",
    "SOUTH ITALIAN, GNATHIAN":   "italiote_greek",
    "SOUTH ITALIAN, LUCANIAN":   "italiote_greek",
    "SOUTH ITALIAN, PAESTAN":    "italiote_greek",
    "SOUTH ITALIAN, SICILIAN":   "italiote_greek",
    "SOUTH ITALIAN, CAMPANIAN":  "italiote_greek",
    "ITALIOTE":                  "italiote_greek",
    "CANOSAN":                   "italiote_greek",
    # Etruscan
    "ETRUSCAN":                  "italic_etruscan",
    "ETRUSCAN GEOMETRIC":        "italic_etruscan",
    "ETRUSCAN SUBGEOMETRIC":     "italic_etruscan",
    "ETRUSCO-CORINTHIAN":        "italic_etruscan",
    "ETRUSCO-CAMPANIAN":         "italic_etruscan",
    "VEIAN":                     "italic_etruscan",
    "CAERETAN":                  "italic_etruscan",
    "FALISCAN":                  "italic_etruscan_faliscan",
    # Other Italic
    "MESSAPIAN":                 "italic_messapian",
    "DAUNIAN":                   "italic_daunian; canosan",
    "CALENIAN":                  "italic_calenian",
    "PEUCETIAN":                 "italic_peucetian",
}

# Fields where we should NOT overwrite (identity / source fields)
SKIP_FIELDS = {
    "gpp_no", "collection", "original_filename", "original_path",
    "cleaned_path", "source", "N_gpp_no", "date_accessioned"
}

# ---------------------------------------------------------------------------
# Load external BAPD fabric lookup
# ---------------------------------------------------------------------------
bapd_fabric = {}
with open(BAPD_EXT, encoding="utf-8-sig") as f:
    for row in csv.DictReader(f):
        bapd_fabric[row["Vase Number"].strip()] = row["Fabric"].strip()

# ---------------------------------------------------------------------------
# Load master metadata
# ---------------------------------------------------------------------------
rows = {}
fieldnames = None
with open(MASTER, encoding="utf-8") as f:
    reader = csv.DictReader(f)
    fieldnames = reader.fieldnames
    for row in reader:
        rows[row["gpp_no"]] = dict(row)

# ---------------------------------------------------------------------------
# Build matched pairs
# ---------------------------------------------------------------------------
pairs = []
for gpp_no in rows:
    if gpp_no.startswith("amph_"):
        num = gpp_no[5:]
        bapd_key = f"bapd_{num}"
        if bapd_key in rows:
            pairs.append((gpp_no, bapd_key, num))

print(f"Matched pairs: {len(pairs)}")

# ---------------------------------------------------------------------------
# Apply squaring-up logic
# ---------------------------------------------------------------------------
report_rows = []

for amph_key, bapd_key, num in pairs:
    amph = rows[amph_key]
    bapd = rows[bapd_key]

    fabric = bapd_fabric.get(num, "")
    culture_from_fabric = FABRIC_TO_CULTURE.get(fabric.upper(), None)

    for field in fieldnames:
        if field in SKIP_FIELDS:
            continue

        av = amph[field].strip()
        bv = bapd[field].strip()

        # --- culture_specific: use BAPD fabric mapping ---
        if field == "culture_specific":
            if culture_from_fabric and culture_from_fabric != av:
                report_rows.append({
                    "amph_gpp": amph_key,
                    "bapd_gpp": bapd_key,
                    "field": field,
                    "amph_old": av,
                    "bapd_old": bv,
                    "new_value": culture_from_fabric,
                    "source": f"bapd_fabric:{fabric}",
                })
                rows[amph_key][field] = culture_from_fabric
                rows[bapd_key][field] = culture_from_fabric
            elif culture_from_fabric is None and av != bv:
                # Fabric not in mapping — flag but don't change
                report_rows.append({
                    "amph_gpp": amph_key,
                    "bapd_gpp": bapd_key,
                    "field": field,
                    "amph_old": av,
                    "bapd_old": bv,
                    "new_value": "NO_CHANGE (fabric not mapped)",
                    "source": f"bapd_fabric:{fabric}",
                })
            continue

        # --- all other fields: prefer non-na, then prefer bapd ---
        av_is_na = av.lower() in ("na", "", "n/a")
        bv_is_na = bv.lower() in ("na", "", "n/a")

        if av == bv:
            continue

        if av_is_na and not bv_is_na:
            new_val = bv
            src = "fill_from_bapd"
        elif bv_is_na and not av_is_na:
            new_val = av
            src = "fill_from_amph"
        else:
            # Both have values and differ — prefer bapd
            new_val = bv
            src = "prefer_bapd"

        report_rows.append({
            "amph_gpp": amph_key,
            "bapd_gpp": bapd_key,
            "field": field,
            "amph_old": av,
            "bapd_old": bv,
            "new_value": new_val,
            "source": src,
        })
        rows[amph_key][field] = new_val
        rows[bapd_key][field] = new_val

# ---------------------------------------------------------------------------
# Write outputs
# ---------------------------------------------------------------------------
with open(OUT_CSV, "w", encoding="utf-8", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows.values())

with open(REPORT, "w", encoding="utf-8", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["amph_gpp", "bapd_gpp", "field", "amph_old", "bapd_old", "new_value", "source"])
    writer.writeheader()
    writer.writerows(report_rows)

print(f"Changes logged: {len(report_rows)}")
print(f"Output: {OUT_CSV}")
print(f"Report: {REPORT}")

# Summary by field
from collections import Counter
by_field = Counter(r["field"] for r in report_rows)
print("\nChanges by field:")
for field, cnt in by_field.most_common():
    print(f"  {cnt:>5}  {field}")
