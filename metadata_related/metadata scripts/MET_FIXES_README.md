# Met Museum Date Fixes — History and Status

## Background

The Met Museum subset of `master_metadata.csv` (collection = `met_nyc`,
gpp_no prefix `met_`) has repeatedly had wrong `date_earliest` / `date_latest`
values. This README is the running record of fix attempts so that the next
audit doesn't start cold.

## Round 1 (March 2023) — original scrape

The original Met data was pulled in early March 2023 (see
`metadata_related/origin_metadata/met_source_metadata/Met_vessel_2023-03-04_*.csv`).
The intake step collapsed many date ranges so that `date_earliest ==
date_latest` (or used placeholder values like `1,1`), losing the proper
date brackets that the Met API supplies.

## Round 2 (April 2026) — `met_date_fixer.py` rescrape

Run date: 2026-04-07.
Inputs:
- `metadata_related/metadata scripts/met_date_fixer.py` — calls the Met public
  API (`collectionapi.metmuseum.org/.../objects/{id}`) once per `met_*` row,
  parses `objectBeginDate`/`objectEndDate` (falling back to a regex over
  `objectDate`), and writes the result both to `master_metadata.csv` and to a
  side log + scrape CSV.

Outputs (under `metadata_related/origin_metadata/met_source_metadata/`):
- `met_scraped_dates.csv` — one row per scraped object (4,942 rows).
- `met_date_fixes.log` — running log. Tally:
  - `FIXED:`   4,557 rows whose dates were changed
  - `OK:`        534 rows whose dates were already correct
  - `ERROR:`     79 rows where the API call failed (object not found etc.)
  - `WARNING:`    1 row where the API responded but no parseable dates
- `met_date_exceptions.csv` — 243 rows still flagged as `not_scraped` (no
  entry in `met_scraped_dates.csv`), most with placeholder `(1,1)` dates.

Paths in the script (`REPO_ROOT / 'data/...'`) are stale; the actual outputs
were relocated under `met_source_metadata/` after the run. Re-running needs
the paths updated to the current `main_data/` and `met_source_metadata/`
layout.

## Round 3 (2026-05-11) — new audit, in progress

Triggered by user spot-checks on two chinese met rows:

| gpp_no       | accession    | master (today)                          | Met API (today)                                       | Verdict |
|--------------|--------------|------------------------------------------|--------------------------------------------------------|---------|
| met_44389    | 1994.605.89  | `-3200..1700`, period=`neolithic; ming`  | `-299..-200`, period=`Warring States Period`           | **Wrong**, by ~3 millennia |
| met_49893    | 1980.413     | `-3000..-2000`, period=`neolithic`       | `objectBegin/End=-3000..-2000`; objectDate=`ca. 2600–2300 BCE` | API-broad date matches; Met's descriptive string is tighter |

### Provenance trace for met_44389

Cross-referencing the 2023 intake CSVs with the round-2 log explains where the
nonsense came from:

| Step  | When        | Source                                | Value                                                                                       |
|-------|-------------|---------------------------------------|---------------------------------------------------------------------------------------------|
| Round 1 raw scrape  | 2023-03-04  | `Met_vessel_2023-03-04 01:53:57_.csv` | `objectBeginDate=-3200`, `objectEndDate=-3200`, `period="Neolithic period to Ming dynasty (1368–1644)"` |
| Master (pre-round-2)| ~2023–2026  | derived from above                    | `date_earliest=-3200, date_latest=1644` (the `1644` came from parsing "1368–1644" out of the period string) |
| Round 2 rescrape    | 2026-04-07  | `met_date_fixes.log`                  | `FIXED: -3200,1644 → -3200,1700` — i.e. Met's API was *still* returning the bad data, just with end shifted to 1700 |
| Today's Met API     | 2026-05-11  | `objects/44389`                       | `objectBeginDate=-299, objectEndDate=-200, period="Warring States Period (475–221 BCE)"` ✓ |

So the chain is:
- **The Met itself had wrong data** for this object in 2023 and still in April 2026.
- The Met cleaned up the record sometime between Apr 2026 and now.
- Our master still carries forward the historical (wrong) values because both
  the 2023 intake and round-2 rescrape captured them faithfully.

### Provenance trace for met_49893

| Step                | When        | Source                                | Value                                                                                       |
|---------------------|-------------|---------------------------------------|---------------------------------------------------------------------------------------------|
| Round 1 raw scrape  | 2023-03-04  | `Met_vessel_2023-03-04 02:06:49_.csv` | `objectBeginDate=-3000`, `objectEndDate=-3000`, `period="Neolithic"`                        |
| Round 2 rescrape    | 2026-04-07  | `met_date_fixes.log`                  | `FIXED: -3000,-3000 → -3000,-2000` (Met expanded the bracket)                                |
| Today's Met API     | 2026-05-11  | `objects/49893`                       | `objectBeginDate=-3000, objectEndDate=-2000`, `objectDate="ca. 2600–2300 BCE"`               |

For this row the numeric bracket is consistent. The tighter `ca. 2600–2300 BCE`
in `objectDate` is information the round-2 scraper deliberately ignored in
favour of the broader numeric bracket — a policy choice, not a bug.

## Plan for round 3

To be decided. Likely:

1. **Re-scrape** all `met_*` rows again against the Met API.
2. **Compare** new scrape against current master, the round-2
   `met_scraped_dates.csv`, AND each row's `objectDate` descriptive string.
3. **Decide policy**: when objectBeginDate/objectEndDate disagrees with the
   `objectDate` century/range string, which wins?
4. **Surface** disagreements between round 2 and round 3 (rows like
   met_44389) for manual inspection before any auto-overwrite.
5. **Update master** only for the chinese subset first (current focus), then
   extend to other cultures.

## Open questions

- The Met has corrected at least one record (met_44389) since April 2026.
  How many others did they fix? A simple way to find out: re-scrape and diff
  against `met_scraped_dates.csv` (round-2 values). Differences = Met-side
  corrections we can pick up for free.
- Should we prefer Met's numeric `objectBeginDate`/`objectEndDate` (often a
  loose century bracket) or the tighter range parseable from the descriptive
  `objectDate` string (e.g. `"ca. 2600–2300 BCE"`)? Round 2 took the broad
  bracket. The user prefers the tighter when available.
- The 243 `not_scraped` rows in `met_date_exceptions.csv` were never given
  proper dates. What's their current state in master?

## File layout (current)

```
metadata_related/
├── metadata scripts/
│   ├── met_date_fixer.py            # round-2 scraper; paths are stale
│   └── MET_FIXES_README.md          # this file
└── origin_metadata/
    └── met_source_metadata/
        ├── Met_vessel_2023-03-04_*.csv   # round-1 raw intake (9 files)
        ├── met_scraped_dates.csv         # round-2 scraped values
        ├── met_date_fixes.log            # round-2 per-row log
        ├── met_date_exceptions.csv       # 243 rows never re-scraped
        ├── met_missing_images.log
        └── met_nyc_missing_from_manifest.csv
```
