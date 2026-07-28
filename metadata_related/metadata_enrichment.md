# Metadata Enrichment from Beazley Datasheet

*Written: 2026-04-02*

---

## Purpose

When new bapd_ or amph_ images are ingested via `intake.py`, their rows in `master_metadata.csv` have only basic fields (gpp_no, original_filename, etc.). This document describes how to backfill metadata from the Beazley reference datasheet.

---

## Source

`data/additional_data/beazley_edited_110520.csv` — 44,219 rows, keyed by `beazley_number`.

**Join key:** `bapd_1000625` or `amph_1000625` → strip prefix → match to `beazley_number` (after removing trailing `.0`).

---

## Fields filled and mappings

| Master column | Beazley source columns | Method |
|---|---|---|
| `collection` | — | From `gpp_no` prefix: `bapd_` → `bapd`, `amph_` → `amphora_collection` |
| `region_made_found` | `fabric_general_region` + `fabric_specific_region` | Concatenate with underscore, omit specific if NA. E.g. `peloponnese_corinth` |
| `object_type` | `shape_generic` + `shape_specific` | Concatenate with underscore, omit specific if NA. E.g. `amphora_neck` |
| `date_earliest` | `vase_earliest_date`, then `fabric_earliest_date` | Vase date preferred; fabric date used only if vase date NA. Set `date_authority` = `source` or `fabric` accordingly |
| `date_latest` | `vase_latest_date`, then `fabric_latest_date` | Same priority as above |
| `date_authority` | — | `source` if vase date used, `fabric` if fabric date used |
| `technique` | `fabric_style_2` + `fabric_style_3` + `fabric_style_4` | Concatenate with underscore, omit NAs. `fabric_style_1` is redundant with `fabric_general_region` — skip it |
| `maker` | `attribution_1` through `attribution_5` | Concatenate with `/`, omit NAs |
| `culture_specific` | `region_made_found` (derived above) | Greek regions → `greek`, `cyprus` → `cypriot`. Italian regions left for manual assignment |
| `region_notes` | `provenance` | Inserted as `provenance: <value>` |

---

## Fill order

Order matters — later steps depend on earlier ones.

1. **`collection`** — from gpp_no prefix (no Beazley lookup needed)
2. **`region_made_found`** — fabric_general + fabric_specific
3. **`object_type`** — shape_generic + shape_specific
4. **`date_earliest` / `date_latest`** — vase dates first, then fabric dates for remaining gaps
5. **`technique`** — fabric_style_2 + 3 + 4
6. **`maker`** — attribution_1 through 5
7. **`culture_specific`** — derived from region_made_found
8. **`region_notes`** — provenance

---

## Fill rules

- Only fill where the target column is NA — never overwrite existing values.
- amph_ numbers are Beazley numbers (amph_1000625 = beazley_number 1000625). Not all amph_ pots are in the Beazley sheet — some came from other sources and use a different numbering scheme (e.g. `amph_50_105`). These will not match and should be skipped.
- When multiple Beazley rows share the same number, take the first.

---

## Greek region → culture_specific mapping

All of the following regions map to `culture_specific` = `greek`:

athens, boeotia, peloponnese_corinth, east_aegean_asia_minor, east_aegean_asia_minor_ionia_miletus, peloponnese_sparta, east_aegean_asia_minor_ionia, crete, cyclades, euboea_euboea, cyclades_thera, east_aegean_asia_minor_samos, east_aegean_asia_minor_lydia, east_aegean_asia_minor_ionia_clazomenae, east_aegean_asia_minor_chios, peloponnese_argos, east_aegean_asia_minor_troad, thessaly, boeotia_tanagra, east_aegean_asia_minor_phyrgia, aegina

`cyprus` → `cypriot`

Italian regions (italy_south_apulia, italy_central, italy_central_villanova, etc.) are not automatically mapped — assign manually.

---

## Results (2026-04-02 run)

| Field | Before | After |
|---|---|---|
| `collection` (bapd_+amph_) | 24,571 filled | 39,652 filled (100%) |
| `region_made_found` | 6,511 | 45,320 |
| `object_type` | 41,249 | 56,308 |
| `date_earliest` | 53,721 | 62,932 |
| `technique` | 30,812 | 44,377 |
| `maker` | 2,305 | 19,754 |
| `culture_specific` | 56,753 | 67,421 |
| `region_notes` | 3,389 | 13,081 |

---

## Not yet used from Beazley

- `archaeological_period` (8,538 rows filled) — could fill `period`
- `combined_earliest_date` / `combined_latest_date` (28,029 rows) — could fill remaining date gaps after vase + fabric
- `culture` (8,610 rows) — partially redundant with the region-based mapping above

---

## British Museum Enrichment from Scraped Data

*Written: 2026-04-04*

---

### Purpose

Enrich British Museum (`bm_london`) collection metadata using scraped data from `bm_scraped_review.xlsx`. Focus on location context and geographic data enhancement.

---

### Source

`data/additional_data/bm_scraped_review.xlsx` — 302 rows with scraped BM data.

**Join key:** Direct match on `gpp_no` field.

---

### Process Overview

**Step 1: Temporary File Creation**
- Created `bm_metadata_enrich.csv` with 302 BM entries for safe testing
- Copied identical column structure from `master_metadata.csv`

**Step 2: Location Data Enrichment**
- Combined `findspot_raw` + `production_place_raw` into crisp sentences
- Filled `region_notes` with archaeological context
- Applied intelligent text processing to create readable location descriptions

**Step 3: Region Extraction**
- Parsed enriched `region_notes` to extract specific regions
- Filled `region_made_found` with geographic identifiers
- Used pattern matching to avoid generic entries

**Step 4: Manual Review & Integration**
- User performed manual quality review and corrections
- Integrated manually edited data into `master_metadata.csv`
- Preserved all manual refinements and data quality flags

---

### Fields Enriched and Results

| Field | Before | After | Method | Improvement |
|---|---|---|---|---|
| `region_notes` | 3/302 | **271/302** | Combined findspot + production data | +268 entries (88.7%) |
| `region_made_found` | 182/302 | **244/302** | Extracted from enriched region_notes | +62 entries (80.8% total) |
| `country_made_found` | 301/302 | 301/302 | Analysis only - field already complete | No enrichment needed |

---

### Enrichment Examples

**Location sentence creation:**
- `findspot_raw`: "Excavated/Findspot: Tell Atchana" → `region_notes`: "Excavated from Tell Atchana"
- `findspot_raw` + `production_place_raw`: "Found in Agona Swedru" + "Made in Ghana" → "Found in Agona Swedru, made in Ghana"

**Region extraction:**
- "Excavated from Marion-Arsinoe (historic), tomb 13" → `region_made_found`: "marion-arsinoe"
- "Made in Höchst" → `region_made_found`: "höchst"
- "Found in Palugama" → `region_made_found`: "palugama"

---

### Data Quality Measures

- **Respected "no data" flags**: Never overwrote existing definitive data absence markers
- **Manual review integration**: Preserved all user corrections and refinements
- **Pattern-based extraction**: Avoided generic locations like "Found in China"
- **Consistent formatting**: Normalized region names to lowercase for consistency

---

### Collection-Wide Impact Assessment (2026-04-04)

**BM London Collection Completeness** (3,816 total entries):

| Field | Present | % Complete |
|---|---|---|
| Country Made Found | 2,213 | 58.0% |
| Date Earliest | 2,064 | 54.1% |
| Date Latest | 2,064 | 54.1% |
| Culture Specific | 2,009 | 52.6% |
| Region Made Found | 1,090 | 28.6% |

*Note: "no data" entries counted as present data*

**Key Finding**: Region Made Found remains the field with greatest enrichment opportunity (28.6% complete), while Country Made Found shows strongest completion (58.0%).

---

*End of document.*
