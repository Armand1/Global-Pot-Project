# Profile generation and QC pipeline

Last updated: 2026-05-07.

## Why this exists

The original profiling run (`run_profiling.py`) included a batch
`rotation_only_procrustes` step that rotated each pot's symmetrized
profile by up to ±15° toward a drifting batch mean. This was the cause
of the wonky tilt in the legacy profiles — `symmetrize_profile` already
produces output that is bilaterally symmetric about a vertical axis by
construction.

The corpus was reprocessed with `run_profiling_oriented.py`, which drops
the Procrustes call entirely.

## Profiling — `run_profiling_oriented.py`

Pipeline per pot:

1. Read mask from OneDrive `images/derived/segmented/<gpp>.png`
2. Extract the longest contour, reparameterise to 750 points
3. `symmetrize_profile`: L/R Karcher mean + adaptive truncation + rescale → 250-point closed contour
4. Karcher mean oriented via correlation with original right side (yRr), then reversed and y-negated so contour starts at the mouth
5. Start-point rotation: point 0 placed at top-centre (x≈0, y=max)
6. Save profile CSV to `profiles_oriented/`, render composite to `profile_composites_oriented/`
7. Compute QC metrics, append a row to `qc_metrics.csv`

Output staging dir:
`~/Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com/My Drive/GPP profiling staging/`

## Start-point fix

All profiles (oriented and legacy) start at x≈0, y=max (top-centre of mouth). The fix is in `profile_functions.py` (after step 14, reparam): find the point with highest y within 10% of y_max that is closest to x=0, then roll the array.

Legacy profiles were rotated by `fix_legacy_start_point.py` and saved to `retruncated_profiles_startfix/` (21,170 rotated, 9,921 unchanged, originals untouched).

## QC metrics — four per pot

- `curvature_integral`: Σ|κ| along the symmetrized contour. Dominant predictor of badness.
- `n_width_extrema`: count of local maxima + minima in width(y) after Savitzky-Golay smoothing (window 9). Fires high on flat dishes due to micro-wobbles; the regression downweights it.
- `convex_hull_ratio`: area(hull)/area(polygon) ≥ 1. Often legitimate (real handles/shoulders), so it acquires a negative coefficient.
- `mouth_offset`: x[0]/max(|x|). Catches profiles whose start point is across the mouth rather than at top-centre. Hard threshold |val| > 0.5 flags these; also included as a regression feature.

## QC calibration — `qc_calibrate.py`

Reads `qc_metrics_all.csv` plus human-curated bad labels from
`profile_QC/bad_profiles/identify/<bucket>/` and `profile_QC/bad_profiles/do not identify/<bucket>/`.
Every file under those trees is treated as `is_bad=1`; the bucket name
is metadata, not a feature.

Pipeline: standardise the four features, stratified 80/20 split,
balanced logistic regression with `class_weight='balanced'`, report
held-out AUC and signed standardised coefficients, refit on all data,
score everything, write `qc_review_queue.csv` sorted by P(bad) desc.

Test AUC at final calibration: 0.942.

## QC rounds

Three rounds of active learning on the logistic regression, followed by
two rounds of PCA-based outlier detection (Mahalanobis distance on PC1–PC5).

| round | method | flagged | bad | good | notes |
|:----:|:----:|:----:|:----:|:----:|:------|
| 1 | logistic | 505 | 419 | 86 | 83% precision |
| 2 | logistic | 126 | 60 | 66 | 48% precision |
| 3 | logistic | 84 | 19 | 65 | 23% precision, stopped |
| 4 | PCA + logistic | 61 | 10 | 51 | includes 13 bad-mouth |
| 5 | PCA | 34 | 0 | 34 | all good, QC complete |

## Final state (2026-05-07)

- **55,065 clean profiles** in `profiles_clean/` and `all_profiles.parquet`
- **734 confirmed bad** across all QC rounds
- **23,976 composites** in `profile_composites_clean/` (oriented pots only; legacy have no composites)
- Bad profiles archived in `profile_QC/bad_profiles/` with labelled composites for future training

## Asset layout (Drive `GPP profiling staging/`)

```
profiles_clean/                      55,065 canonical profile CSVs
profile_composites_clean/            23,976 canonical composites (oriented only)
all_profiles.parquet                 13,766,250 rows × 4 cols
                                     (55,065 pots × 250 points)
segmentation_output/
    masks/                           35,659 (original model)
    masks_retrained/                 67,391 (retrained model)
    mask_overlays/                   35,659
    mask_overlays_retrained/         67,391
    segmentation_status.csv
    segmentation_status_retrained.csv
    mask_review.json
    mask_review_retrained.json
    mask_edits.json
    bm_corrupted_ids.txt
```

## Local QC assets (`profiling_related/profile_QC/`)

```
bad_profiles/
    identify/<bucket>/               labelled bad composites (668 images)
    do not identify/<bucket>/        labelled bad composites (7 images)
    profiles/                        688 bad profile CSVs
qc_metrics_all.csv                   55,791 rows (corpus + bads)
qc_review_queue.csv                  full corpus scored by P(bad)
QC rounds/
    qc_calibrate.py                  logistic regression script
    profile_qc_pipeline.md           this document
compute_bad_metrics.py               compute metrics for bad pots
reprofile_bads.py                    reprofile bad pots from masks
```

## Manifest semantics

- `mask_status = 'keep'` → eligible for profiling
- `mask_status = ''` → not eligible; 734 confirmed bads set here for resegmentation
- `profile_present = 1` → has a profile in the clean parquet (55,065 pots)
- `run_profiling_oriented.py` skips pots with `profile_present=1` and only processes pots with `mask_status='keep'` that haven't been profiled yet

## OneDrive provenance

Profiling reads masks from OneDrive `images/derived/segmented/`. The
`review_masks_SAM_retrained.py` script rclone-copies approved masks from
Drive to OneDrive, so profiles reflect any modifications made during
mask QC review.
