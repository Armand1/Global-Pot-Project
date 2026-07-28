# Segmentation Workflow

*Last updated: 2026-04-02*

---

## Philosophy

The pipeline is split into three independent stages: **segment**, **review**, **profile**. Each stage has its own notebook or tool, its own dependencies, and produces outputs that can be inspected before moving to the next stage. This avoids the dependency hell of a monolithic pipeline and makes quality visible at every step.

---

## Locations

| What | Where | Type |
|------|-------|------|
| Segmentation notebook | GitHub repo `scripts/segmentation.ipynb` | Code |
| Review tool | GitHub repo `scripts/review_masks.py` | Code |
| Model weights | Google Drive `MyDrive/GPP segmentation/deeplabv3plus_pottery.pth.tar` | 274MB, static |
| Manifest (source of truth) | GitHub repo `data/manifests/originals_manifest.csv` | Updated by viewer |
| Manifest (Colab copy) | Google Drive `MyDrive/GPP segmentation/originals_manifest.csv` | Pushed by viewer via rclone, identical to local |
| Original images | OneDrive `Global Pot Project  Master/images/originals/` | 77,612 images, immutable |
| Mask overlays (review aids) | Google Drive `MyDrive/GPP profiling staging/segmentation_output/mask_overlays/` | Disposable JPGs |
| Mask PNGs (working) | Google Drive `MyDrive/GPP profiling staging/segmentation_output/masks/` | Intermediate, pre-review |
| Segmentation status CSV | Google Drive `MyDrive/GPP profiling staging/segmentation_output/segmentation_status.csv` | Append-only log |
| Approved masks (final) | OneDrive `Global Pot Project  Master/images/derived/segmented/` | Pushed by viewer via rclone |
| Review decisions | Google Drive `MyDrive/GPP profiling staging/segmentation_output/mask_review.json` | Session state |
| rclone config | Google Drive `MyDrive/rclone.conf` | Colab uses this to reach OneDrive |

### Google Drive sync on Mac

Google Drive for Desktop syncs `MyDrive/` to:
```
~/Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com/My Drive/
```
The viewer reads overlays and masks directly from this sync folder. No manual downloads needed.

---

## The Loop

```
┌─────────────────────────────────────────────────────────┐
│                        COLAB                            │
│                                                         │
│  1. Read manifest from Google Drive                     │
│  2. Select pots where profile_present=0                 │
│     AND mask_status is empty                            │
│  3. Fetch originals from OneDrive via rclone            │
│  4. Segment (rembg or DeepLabV3+ by collection)         │
│  5. Save masks + overlays + status CSV to Google Drive  │
│                                                         │
│  ↓ Google Drive auto-syncs to Mac                       │
└─────────────────────────────────────────────────────────┘
                          ↓
┌─────────────────────────────────────────────────────────┐
│                     LOCAL MAC                           │
│                                                         │
│  6. Run: python3 scripts/review_masks.py                │
│     - Reads overlays from Google Drive sync folder      │
│     - Skips pots already reviewed in manifest           │
│     - Review each pot: Keep / Reject / Fix / Bad        │
│                                                         │
│  7. Hit "Approve" on final page                         │
│     a. Writes mask_status + mask_date to local manifest │
│     b. rclone pushes manifest to Google Drive           │
│     c. rclone pushes kept masks to OneDrive             │
│                                                         │
│  ↓ Manifest on Drive now has reviewed pots marked       │
└─────────────────────────────────────────────────────────┘
                          ↓
              Back to step 1 — next batch
              (Colab skips all reviewed pots)
```

---

## Collection-Specific Segmentation

Different collections have different backgrounds and different problems. The notebook routes each pot to the right method based on its `gpp_no` prefix.

| Prefix | Background | Method | Notes |
|--------|-----------|--------|-------|
| `bj_`, `tp_` | Clean white | rembg only | Near-perfect. ~98% kept on visual review. |
| `bapd_`, `louvre_`, `met_`, `va_`, `bm_` | Complex/varied | DeepLabV3+ only | Handle removal unreliable. |
| `amph_`, `m_`, `mp_` | Mixed | Both (intersection) | White-on-grey can fail. |

### Why not one method for all?
- **rembg** works by saliency — great on clean backgrounds, fails on complex ones.
- **DeepLabV3+** was trained on complex backgrounds — fails on clean white (includes shadows, misses edges).
- Neither reliably removes handles. DeepLabV3+ was trained to, but doesn't always succeed.

---

## Mask Format

- **PNG**, single channel, 8-bit
- **Black pot on white background** (0 = pot, 255 = background)
- This is the format the profiling pipeline expects
- Filename matches `gpp_no`: e.g. `bj_1000_0.png`

---

## Manifest Columns

The manifest (`originals_manifest.csv`) has two segmentation-related columns:

| Column | Values | Meaning |
|--------|--------|---------|
| `mask_status` | `keep` / `reject_mask` / `fix_pot` / `bad_pot` / empty | Review decision |
| `mask_date` | ISO date / empty | When reviewed |

- **empty** = not yet segmented or not yet reviewed → eligible for segmentation
- **keep** = mask approved → mask on OneDrive, ready for profiling
- **reject_mask** = segmentation failed → will not be profiled with current mask; may be re-segmented with improved model
- **fix_pot** = image needs manual intervention (upside-down, two pots, etc.) → fix image, clear status, re-segment
- **bad_pot** = should never have entered dataset → permanent exclusion from segmentation

The segmentation notebook (Cell 3) only selects pots where `profile_present == 0` AND `mask_status` is empty. This means:
- Kept pots are not re-segmented (they're done)
- Rejected pots are not re-segmented (until mask_status is manually cleared)
- Bad pots are never re-segmented

---

## Quality Metrics

The segmentation notebook computes two metrics per pot:

| Metric | Threshold | Meaning |
|--------|-----------|---------|
| `mask_coverage` | 0.05 – 0.92 | Fraction of image that is pot. Too low = missed pot, too high = background included |
| `mask_n_components` | ≤ 3 | Number of disconnected mask regions. High = fragmented mask |

A pot **auto-passes** if both thresholds are met. Auto-pass/fail sets the default in the viewer (accept vs reject) but the human reviewer makes the final call.

### Known acceptable defects
- Minor fragmentation (comp 3–5 with small rim fragments) — symmetrization in profiling washes these out
- One-sided mask errors — left/right averaging corrects these
- Ragged rims/bases — profiling applies flat top/bottom cuts

### Known unacceptable defects
- Handles included in mask — profile will include handle outline
- Large background chunks — profile will have wrong shape
- Lids included — profile will be wrong
- Labels/placards touching pot — included in mask by rembg

---

## Dependencies

### Segmentation notebook (Colab)
```
pip install albumentations rembg onnxruntime --no-deps -q
pip install qudida pymatting -q
```
- `--no-deps` is critical — without it, albumentations pulls a new numpy that breaks Colab's C extensions
- `pymatting` is a rembg dependency that `--no-deps` skips — must be installed explicitly
- NO Pillow upgrade, NO NumPy changes
- Always use T4 GPU runtime (Runtime → Change runtime type → T4 GPU)
- Cell 4 auto-skips DeepLabV3+ loading for rembg-only batches (bj_, tp_) to avoid OOM
- rclone installed via `apt-get`

### Review tool (local Mac)
- Python 3 (standard library only — no pip installs needed)
- rclone (for pushing manifest and masks on approve)
- Google Drive for Desktop (for reading overlays)

---

## What Lives Where — Summary

```
GitHub repo (local Mac)
├── data/manifests/originals_manifest.csv    ← source of truth
├── scripts/segmentation.ipynb               ← upload to Colab
└── scripts/review_masks.py                  ← run locally

Google Drive
├── GPP segmentation/
│   ├── originals_manifest.csv               ← copy, pushed by viewer
│   ├── deeplabv3plus_pottery.pth.tar        ← model weights
│   └── Colab Notebooks/DeepLabV3Plus.py     ← architecture (legacy)
└── GPP profiling staging/
    └── segmentation_output/
        ├── mask_overlays/*.jpg               ← disposable, for review
        ├── masks/*.png                       ← working copies
        ├── segmentation_status.csv           ← append-only log
        └── mask_review.json                  ← viewer session state

OneDrive (Global Pot Project  Master)
├── images/originals/                        ← 77,612 source images
└── images/derived/segmented/                ← approved masks (pushed by viewer)
```

---

## Active Learning — Retraining from Hand-Corrected Masks

*Added 2026-04-13*

### Rationale

The original DeepLabV3+ model was trained on ~1k labelled images. It generally performs well but fails on structurally complex pots — lids that merge into the body, flared feet touching square plinths, figural handles, trefoil lips, etc. Rather than hand-label a fresh batch from scratch, we use the review tool itself as a labelling interface. Every time a reviewer fixes a flawed mask with a click or two of MobileSAM, the corrected mask is saved and logged. Accumulated over a batch, these corrections form a high-value training set: by construction they concentrate on exactly the cases the current model gets wrong.

### Mechanism

`review_masks_SAM.py` adds Add/Subtract edit modes on top of the existing review UI. In edit mode a click sends a point prompt to MobileSAM, which segments the region under the click; a second click (shift-click to exclude) refines. Committing the edit:

1. Overwrites `masks/{gpp_no}.png` with the corrected mask.
2. Regenerates `mask_overlays/{gpp_no}.jpg` so the view updates in place.
3. Appends an entry to `mask_edits.json` (in the same Drive folder) with the `gpp_no`, mode, and timestamp for each click session.

`mask_edits.json` is the source of truth for "which masks in the kept pile are hand-corrected."

### Retraining strategy

When a reasonable corpus has accumulated (~1k hand-corrected masks is the rough target for a first round):

1. **Assemble a mixed training set.** Do **not** train only on edited pots — they are biased toward hard cases by construction, and training exclusively on them risks forgetting what an easy pot looks like. Mix the edited masks with a comparable number of auto-pass kept masks (randomly sampled, stratified by collection).
2. **Retrain DeepLabV3+** with this combined set. The edited masks can be weighted higher (2–3×) in the loss if the hard-case signal seems weak.
3. **Re-run segmentation** over all pots still pending review using the retrained model.
4. **Review the new output.** Failure cases should now be fewer and structurally different — typically harder, rarer pot shapes. Edit those.
5. **Iterate.** Two or three rounds of segment → edit → retrain usually hits diminishing returns. Effort per round drops sharply if the loop is working.

### Tracking improvement

Since `mask_edits.json` has timestamps and `mask_date` in the manifest records when each pot was reviewed, the ratio `pots_edited / pots_reviewed` can be computed per time window. A falling ratio across rounds is direct evidence that retraining is reducing the failure rate. If the ratio plateaus, either the remaining failures are fundamentally hard (exotic shapes with little training data to draw on) or the model has hit its capacity — either way, a signal to stop iterating.

### Caveats

- **Edit quality matters.** MobileSAM is excellent on well-defined boundaries but can miss subtle seams. Reviewers should inspect the preview before committing; an incorrect edit pollutes the training signal.
- **Do not overwrite manually labelled ground truth.** If any masks in `images/derived/segmented/` came from the original hand-labelled 1k, they should be copied aside before enabling SAM editing on those pots.
- **Edited status is additive.** `mask_edits.json` does not modify `mask_status` — an edited pot still needs to be approved (Keep) to end up in the final kept set. This keeps the review decision separate from the editing decision.

