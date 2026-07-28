# Global Pot Project — Image Curation Pipeline

*Last updated: March 2026*

---

## Overview

Before images can be ingested into the project (via `intake.py`), they must be curated: assessed for quality, deduplicated, and the best representative image selected where multiple views of a pot exist. This document describes the general curation workflow and the tools developed to support it.

This workflow applies whenever a large batch of new images is being considered for accession, regardless of source. Each new batch will have its own characteristics (naming conventions, shooting conditions, proportion of usable images), but the pipeline structure is the same.

---

## Pipeline stages

### 1. Audit and sort incoming images

**Goal:** Understand what is in the incoming batch and sort images into categories before any further work.

Script: none — ad hoc Python at the command line or via a notebook.

For each incoming folder, determine:
- Which pots are **already in the manifest** (matched by canonical ID or pot number)
- Which are **new pots with a single image** (singletons)
- Which are **new pots with multiple images** (multiples)

Move images into flat folders accordingly:

| Folder | Contents |
|---|---|
| `in_manifest/` | Images for pots already ingested — further split below |
| `not_in_manifest_unique/` | New pots, one image each |
| `not_in_manifest_multiples/` | New pots, two or more images |

For pots already in the manifest, check whether they have a segmentation profile (`profile_present`):
- **Profile present:** discard — pot is fully processed, no action needed
- **No profile:** keep as `in_manifest_alt/` — alternative views that may yield a better profile

Remove true duplicates (same MD5) during sorting.

---

### 2. Select best image for multiples

**Goal:** Reduce multiples to one image per pot — the best candidate for segmentation.

**Tool:** `scripts/select_multiples.py`

A local web viewer. For each pot, all images are shown side by side in `img_N` order. Controls:
- Click an image → selects it as the best, advances to the next pot
- `→` (or Next button) without clicking → records "none suitable", advances
- `←` → go back

Selections are saved to `selections.json` in the folder after every click. Sessions are resumable.

**ML acceleration:** Once a sufficient training set of manual selections exists (~2,000+ pots), a quality classifier can be trained to pre-score all remaining images (see Section 4). This allows pre-ranking pots so that manual review concentrates on uncertain cases rather than the full set.

---

### 3. Quality control — review selected images

**Goal:** Reject images unsuitable for segmentation (poor background, partial view, heavy damage, decoration-only views, etc.).

**Tool:** `scripts/review_selected.py`

A local web viewer. One pot at a time. For folders with multiples, shows all images with the AI-best pick highlighted; the user can click any image to override the selection. Controls:
- `→` (or Keep button) → keep current selection, advance
- Click image → select that image as the keep
- `R` (or Reject button) → reject the pot entirely, advance
- `←` → go back

Saves to `rejections.json` after every action. Resumable across sessions.

Works on both singletons (`for_intake/`) and multiples (`not_in_manifest_multiples/`). For singletons there is only one image per pot; for multiples it shows all views.

**Export:** Run with `--export` to:
- Copy selected/kept images to `for_intake/`, renamed to `bapd_####.jpg` format
- Move rejected images to `rejected_qc/`
- Pots with no explicit decision default to the AI best pick

---

### 4. ML quality scoring (DINOv2)

**Goal:** Score images by quality to prioritise review effort and automate selection in large batches.

**Script:** `scripts/train_quality_classifier.py`

**Model:** DINOv2 (`facebook/dinov2-base`, ViT-B/14, 768-dim CLS token) via HuggingFace Transformers. Embeddings computed on Apple MPS (`PYTORCH_ENABLE_MPS_FALLBACK=1`).

**Training signal:**
- From multiples: selected image = good; all unchosen images + all images from "none" pots = bad
- From singletons: kept = good; rejected = bad

**Classifier:** Logistic regression on L2-normalised DINOv2 embeddings. Trained with `class_weight='balanced'` to handle class imbalance.

**Output:** `ranked_candidates.csv` — one row per unlabeled pot, sorted by quality score descending. For each pot, the highest-scoring image is nominated as the best pick. This file is read by `review_selected.py` to display images in best-first order.

**Embeddings are cached** to `data/dino_cache/` so that re-runs after new labels are added do not re-embed the whole dataset.

**Note on transferability:** DINOv2 embeddings are general-purpose visual features and transfer well across image sources. However, the logistic regression boundary is trained on a specific batch's characteristics (background style, shooting conditions, image quality distribution). When processing a new batch from a different source, a new training set should be assembled and the classifier retrained. The embedding step can be reused; only the classifier weights need updating.

---

### 5. Intake

**Goal:** Copy curated images to OneDrive originals, update metadata and manifest.

**Tool:** `scripts/intake.py`

Run on the `for_intake/` folder once curation and QC are complete. Files must already be named as `bapd_####.jpg` (or other canonical `gpp_no` format) before intake.

`intake.py` will:
1. Copy each image to OneDrive originals
2. Verify the copy by MD5 checksum
3. Add or update a row in `master_metadata.csv`
4. Regenerate the manifest (reusing cached checksums for existing files — fast)

Commit `data/master_metadata.csv` and `data/manifests/originals_manifest.csv` to git after intake.

---

### 6. Periodic validation

**Tool:** `scripts/validate.py`

Run periodically (e.g. monthly) to check archive integrity:
- Files on OneDrive not in manifest
- Files in manifest missing from OneDrive
- Checksum mismatches (possible corruption)
- Pots in metadata with no registered original

Use `--no-md5` for a fast structural check without full re-checksumming.

---

## Summary of scripts

| Script | Purpose |
|---|---|
| `intake.py` | Register images into manifest and metadata |
| `validate.py` | Audit archive integrity |
| `select_multiples.py` | Manually select best image from multiples |
| `review_selected.py` | QC review — keep or reject; supports multi-view |
| `train_quality_classifier.py` | Train DINOv2 + logistic regression quality scorer; rank unlabeled images |
| `view_multiples.py` | Simple read-only viewer for browsing multi-image pots |
| `review_masks.py` | Segmentation mask QC — keep, reject, flag, or mark bad; syncs to manifest, Drive, and OneDrive |

---

## Typical workflow for a new batch

```
1. Audit folder → sort into in_manifest / unique / multiples
2. select_multiples.py → manually label ~2,000 pots
3. train_quality_classifier.py → score remaining multiples
4. review_selected.py → QC review (best-first via ranked_candidates.csv)
5. review_selected.py --export → copy to for_intake/, reject bad images
6. intake.py → ingest for_intake/ into OneDrive + manifest
7. git commit data/
```

---

## Mask review (`review_masks.py`)

### Purpose

After segmentation (run on Colab), `review_masks.py` provides a local browser-based viewer for visually inspecting mask overlays and recording keep/reject decisions. It reads overlays from Google Drive sync, writes decisions to the manifest, pushes the manifest back to Google Drive (so Colab sees it), and pushes kept masks to OneDrive (for profiling).

### Where things live

| Item | Location |
|---|---|
| Overlay images | Google Drive: `GPP profiling staging/segmentation_output/mask_overlays/` |
| Raw masks | Google Drive: `GPP profiling staging/segmentation_output/masks/` |
| Segmentation status CSV | Google Drive: `GPP profiling staging/segmentation_output/segmentation_status.csv` |
| Session decisions | Google Drive: `GPP profiling staging/segmentation_output/mask_review.json` |
| Manifest (updated on approve) | `main_data/originals_manifest.csv` |
| Kept masks (pushed on approve) | OneDrive: `Global Pot Project  Master/images/derived/segmented/` |

### Basic usage

```bash
cd segmentation_related/
python3 review_masks.py
```

Opens a browser at `http://localhost:8768`. Pots are shown newest-first in batches of 200 (default). Each pot displays its mask overlay with a green (auto-pass) or red (auto-fail) border.

### Controls

| Key / Button | Action |
|---|---|
| `→` or Keep | Keep mask, advance |
| `R` or Reject | Reject mask (bad segmentation) |
| `F` | Flag pot for manual fix (e.g. upside-down, two pots in frame) |
| `B` | Bad pot (should never have entered the dataset) |
| `←` | Go back to previous pot |
| Undo button | Clear decision for current pot |

### End of batch

At the end of each batch you get three options:

1. **Approve** — writes all decisions to `originals_manifest.csv` (columns `mask_status`, `mask_date`), pushes manifest to Google Drive via rclone, and pushes kept masks to OneDrive. Approved pots are removed from the queue.
2. **Next batch** — loads the next batch of unreviewed pots. (Click Approve first to save the current batch, or decisions remain in `mask_review.json` for the next session.)
3. **Go back to start** — return to pot 1 of the current batch to re-check decisions.

### Resuming

Sessions are resumable. On restart, the viewer skips pots that already have a `mask_status` in the manifest (previously approved) and jumps to the first undecided pot in `mask_review.json`.

### Command-line options

```
--batch-size N     Pots per batch (default: 200)
--height N         Image display height in pixels (default: 600)
--port N           Local server port (default: 8768)
--collection PFX   Show only pots whose gpp_no starts with PFX
--sample-file CSV  Show only pots listed with sample=1 in the CSV
```

### Filtering to a collection

To review only pots from a specific collection (e.g. Taipei Palace Museum):

```bash
python3 review_masks_SAM.py --collection met_
```

Other useful prefixes: `met_`, `bapd_`, `bm_`, `bp_`, `louvre_`, `va_`.

### Filtering to sampled Greek pots

The file `analysis/greek_profiling_sample.csv` contains all unprofiled Greek pots with columns `gpp_no`, `region`, `shape`, `century`, `group_id`, and `sample`. Pots marked `sample=1` (5,752 pots) were randomly selected to bring every region × shape × century class to at least 50% profiled coverage. Pots marked `sample=0` (14,725 pots) are reserves grouped by `group_id`.

To review only the sampled pots:

```bash
python3 review_masks.py --sample-file ../analysis/greek_profiling_sample.csv
```

If a sampled pot turns out to be unusable (bad image, reject mask, etc.), find a replacement from the same `group_id` in the CSV — the reserves are there for exactly this purpose.

You can combine filters:

```bash
python3 review_masks.py --collection bapd_ --sample-file ../analysis/greek_profiling_sample.csv
```

### Typical mask review workflow

```
1. Run segmentation on Colab → outputs land in Google Drive
2. Wait for Google Drive to sync to Mac
3. python3 review_masks.py [--collection X] [--sample-file Y]
4. Review batch: → keep, R reject, F fix, B bad
5. End of batch → Approve (syncs manifest + masks)
6. Next batch → repeat
7. git commit main_data/originals_manifest.csv
```
