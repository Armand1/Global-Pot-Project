# Segmentation & Profile Quality — Findings Log

*Written: 2026-03-31*

---

## Overview

During the first real runs of the profiling pipeline (batches covering amph_, bj_, tp_, bapd_ collections), rejection rates were far higher than acceptable (~50–67% overall). This document records what was learned about failure modes by collection.

---

## What DeepLabV3+ Is Supposed to Do

The model was trained to do two things:
1. **Remove the background** — isolate the pot from whatever is behind it.
2. **Remove lids and handles** — segment only the body of the pot, so that the profile (silhouette from rim to base) is unambiguous.

The training data was drawn from BAPD, Louvre, Met, V&A, and related collections — pots photographed against varied, often complex backgrounds.

---

## Failure Modes by Collection

### bj_ / tp_ (Beijing Palace Museum, Taipei Palace Museum)

These pots are photographed against a **clean white background**, often on a plain plinth. They are the easiest images visually, but the pipeline had ~50% failure rate on them.

**Observed problems:**
- DeepLabV3+ performs poorly on clean-background images because it was not trained on them. The model expects complex backgrounds and may confuse the white background for part of the pot or fail to segment meaningfully.
- **Shadows** cast by the pot on the white background are included in the mask — the mask extends beyond the true pot boundary.
- Lid/handle removal was inconsistent.

**What works better:**
- `rembg` (U2Net background removal) works well on these clean-background images — it correctly isolates the pot from the white background without the shadow problem.
- The current pipeline applies `rembg` to all images and intersects the result with the DeepLabV3+ mask (`mask = seg_mask & bg_mask`). This helps for bj_/tp_ but is not a full fix.

**Likely correct approach:**
- For bj_/tp_: skip DeepLabV3+ entirely and use rembg output alone as the mask. The pots rarely have lids/handles that need removing, and rembg handles the clean background well.

---

### bapd_ (Beazley Archive Pottery Database)

These are complex ancient pottery photographs — often against grey/graduated backgrounds, frequently with handles, feet, and painted decoration that confuses segmentation.

**Observed problems:**
- **Lid and handle removal is not working.** The model was trained to remove these features, but in practice the handles remain in the mask. This causes the contour extraction to include handles in the outline, which ruins the profile.
- Background removal is functioning (the pot is being segmented), but the mask includes too much.

**Likely correct approach:**
- Retain DeepLabV3+ for bapd_ (it was trained on this type of image).
- Investigate whether the handle/lid removal failure is a threshold issue or a model limitation.
- Do NOT apply rembg to bapd_ — rembg was designed for clean backgrounds and performs poorly on complex photographic backgrounds. Applying rembg + DeepLabV3+ intersection to bapd_ actually makes things worse, as rembg may strip the background correctly but DeepLabV3+ may see an unfamiliar (white-bg) image.

---

## Pipeline QC Metrics

The pipeline auto-rejects pots based on four criteria:

| Criterion | Threshold | Notes |
|-----------|-----------|-------|
| Mask coverage | < 0.05 or > 0.92 | Pot too small or fills entire frame |
| Mask components | > 3 | Fragmented mask = bad segmentation |
| Contour extraction | Failed flag | `binarize()` or `get_outline_contour()` returned null |
| Curvature score | > 500 | Pathological profile shape |

These thresholds were set conservatively. After fixing the segmentation approach, thresholds may need re-tuning.

---

## Mask Overlay Diagnostic

A mask overlay output was added to the pipeline (step in Phase 1): the original image is saved with the segmentation mask overlaid in 50% red, allowing visual inspection of what the model segmented. These are saved to `{STAGING_DIR}/mask_overlays/`. This has not yet been successfully retrieved from Drive due to an unrelated file-sync issue (see `colab_pillow_numpy_issue.md`), but the infrastructure is in place.

---

## Training Images Test

A batch (`batch_train_test`) of 20 images drawn from the original training set was queued to diagnose whether failures are due to pipeline bugs or model quality. This test has not yet been completed due to the Colab environment issues.

---

## Recommended Architecture: Collection-Specific Segmentation

The key insight is that different collections need different segmentation strategies:

| Collection prefix | Background type | Recommended approach |
|-------------------|----------------|----------------------|
| bj_, tp_ | Clean white | rembg only, no DeepLabV3+ |
| bapd_, louvre_, met_, vam_ | Complex/varied | DeepLabV3+ only, no rembg |
| amph_ | TBD | Test to determine |

This requires adding a collection-detection step in Phase 1 (the `gpp_no` prefix is sufficient) and branching the mask generation accordingly.

---

## Next Steps

1. Fix Colab environment (see `colab_pillow_numpy_issue.md`) so the pipeline can actually run.
2. Retrieve and examine mask overlays to confirm the segmentation failure modes described above.
3. Run `batch_train_test` (training images) to establish a baseline success rate.
4. Implement collection-specific segmentation branches in `pipeline_helpers.py`.
5. Re-run bj_/tp_ batch with rembg-only approach and verify improved pass rate.

---

*End of log.*
