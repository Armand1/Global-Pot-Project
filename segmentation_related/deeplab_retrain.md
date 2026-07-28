# DeepLabV3+ Retrain — April 2026

Context doc for the segmentation model retrain. Sibling of
`deeplab_retrain.ipynb` and `segmentation_2.0.ipynb`.

## Goal

Fine-tune the existing `deeplabv3plus_pottery.pth.tar` checkpoint on a ~9× larger
labelled set so that the SAM/lasso refinement rate on new segmentation batches
drops from ~50% to ~10%, especially on handled/hard shapes (amphorae, kraters,
hydriae, ewers).

## Training data

Combined set lives on Google Drive under `GPP segmentation/`:

| Folder | Count | Notes |
| --- | --- | --- |
| `labelled_images/` | 1,427 old + 8,474 new = 9,901 total (target) | JPGs. Old set is ~512² pre-squared; new set is at native resolution. |
| `labelled_masks/` | matches above | PNGs. `0=pot, 255=bg`. Dataloader inverts to `1=pot, 0=bg`. |

Currently being populated from:
- **Old (hand-labelled):** already in place, untouched — gold standard from original training.
- **New (vetted keeps, "training set 2"):** copied from
  - Originals: `OneDrive:"Global Pot Project  Master"/images/originals/{gpp_no}.jpg` → `labelled_images/`
  - Masks: `GPP profiling staging/segmentation_output/masks/labelled_masks_2/{gpp_no}.png` → `labelled_masks/`

### How the new "training set 2" was built (2026-04-15)

All in `GPP profiling staging/segmentation_output/`:

1. Seeded from `mask_edits.json` (1,399 SAM/lasso-edited IDs). 80 of these had
   `mask_status != 'keep'` in `originals_manifest.csv` — returned to parent
   folders. Leaves 1,319 hand-refined pairs.
2. All remaining `mask_status='keep'` overlays moved to
   `mask_overlays/candidate_labelled_overlays_2/` (16,967 initially).
3. **tp_/bj_ bowl+cup cap:** 8,905 in the candidate pool, sampled down to
   **300 stratified proportional** (tp_bowl 163, tp_cup 39, bj_bowl 90, bj_cup 8;
   seed=42). The 8,605 rejects returned to parent `mask_overlays/`.
   Reasoning: Chinese bowls/cups are monotonous and already segmented cleanly by
   rembg — teaching the model more of them is wasted capacity.
4. User hand-vetted the remaining candidates, promoting 8,105 overlays into
   `mask_overlays/labelled_overlays_2/`. Masks synced from `masks/` into
   `masks/labelled_masks_2/`. The two `labelled_*_2` folders hold **9,424
   identical IDs**.
5. **Overlap with old set:** 396 IDs present in both the new set 2 and the old
   `labelled_images/`. Eyeballed side-by-side — reassuringly similar. Decision:
   **keep the old hand-labels**, skip overwriting. Net additions to training:
   9,424 − 396 = **9,028 new pairs** (of which 554 were copied before a shell
   interrupt; remaining 8,474 launched via rclone background jobs).
6. **bj_ manifest cleanup:** 371 bj_ keeps had missing overlays (purged
   earlier); `mask_status` and `mask_date` reset to `''` in
   `originals_manifest.csv` so they get redone. Backup:
   `originals_manifest.csv.bak_pre_bj_blank_20260415_130826`.

### Prefix composition of training set 2 (9,424 pairs)

tp 4,387 · bapd 1,609 · bj 1,300 · met 829 · va 615 · m 395 · bm 184 ·
louvre 96 · amph 8 · mp 1.

List at `~/training_set_2_ids.csv`.

## Model + transforms

**Architecture:** `DeepLabV3Plus.py` (unchanged) at
`GPP segmentation/Colab Notebooks/DeepLabV3Plus.py`. Starting weights:
`GPP segmentation/deeplabv3plus_pottery.pth.tar`. Checkpoint format is a dict
with `state_dict` + metadata.

**Transform pipeline — identical for training and inference** (this is the whole
point of staging the new masks at native resolution rather than pre-processing):

```
pad_to_square(mode='edge')  # no-op on already-square old set
Resize(640, 640)
Normalize(mean=0, std=1, max_pixel_value=255)  # pixels → [0,1]
ToTensor
```

Train only: `HorizontalFlip(p=0.5)` + `Affine(rotate=±10°, scale=0.9–1.1,
translate=2%, p=0.5)` + `RandomBrightnessContrast(±15%, p=0.3)` in front of
`Resize`. Mask geometry follows image geometry (Albumentations pairs them).

## Training recipe

- **Fine-tune, not scratch.** Load the old `.pth.tar` state, keep training.
- **Loss:** `0.5 * BCEWithLogitsLoss + 0.5 * Dice`. BCE stable, Dice robust to
  fg/bg imbalance — no manual class weighting.
- **Optimizer:** AdamW `lr=1e-4`, weight_decay `1e-4`.
- **Scheduler:** CosineAnnealingLR over NUM_EPOCHS.
- **Mixed precision** (`torch.cuda.amp`) → batch=16 fits on T4 with headroom.
- **Val split:** random 10%, seed=42. Not stratified — set is diverse enough.
- **Epochs:** 25 (fine-tunes converge in 20–40; we save `best.pth.tar` by
  val_loss so overtraining isn't catastrophic).

**Explicitly NOT doing** (revised after 2026-04-15 discussion):
- No shape_general or prefix-based dataset balancing beyond the bowl/cup cap.
  Real failure modes are fussy handles and bad photos — `shape_general` doesn't
  capture them, and user has already surfaced hard cases during mask review.
- No loss weighting by shape.

## Training results (2026-04-16)

25-epoch overnight run on Colab T4. Total wall time ~6 hours.

| Epoch | Train loss | Val loss | Val IoU | LR |
|------:|-----------:|---------:|--------:|---:|
| 1 | 0.1450 | 0.1042 | 0.9208 | 9.96e-05 |
| 5 | 0.0533 | 0.0423 | 0.9601 | 9.05e-05 |
| 10 | 0.0333 | 0.0391 | 0.9642 | 6.55e-05 |
| 15 | 0.0221 | 0.0238 | 0.9742 | 3.45e-05 |
| 20 | 0.0168 | 0.0166 | 0.9792 | 9.55e-06 |
| 25 | 0.0127 | 0.0150 | 0.9809 | 0.00e+00 |

- **Best val loss:** 0.0150 at epoch 25.
- **Final IoU:** 0.9809 — very strong for binary pot segmentation.
- **No overfitting:** train/val loss tracked closely throughout. One transient
  val spike at epoch 10 (val=0.039, IoU dipped to 0.964) recovered immediately —
  likely a noisy validation batch.
- **Convergence:** textbook cosine-decay fine-tuning curve. Most learning in
  epochs 1–13; declining LR squeezed out the last few tenths.
- **Checkpoint:** `GPP segmentation/retrain_checkpoints/best.pth.tar`

## Held-out evaluation (2026-04-16) — SUCCESS

`segmentation_2.0.ipynb` updated to point at `best.pth.tar` and output to
`masks_retrained/` + `mask_overlays_retrained/` for side-by-side comparison.

**Held-out sample:** 100 pots drawn from `originals_manifest.csv` with:
- `mask_status` = blank (never reviewed — guaranteed not in training set)
- `profile_present` = 0
- Collection: bapd_ or louvre_ (DeepLab-routed, handle-heavy)
- met_ and va_ had no eligible pots (all previously reviewed)

Final composition: 96 bapd_ + 4 louvre_. List at
`segmentation_related/held_out_test_100.txt`.

**Results:**
- **Target met.** Estimated <10% of masks will need manual editing in
  `mask_viewer_SAM` to reach profiling standard (down from ~50% with the old
  model).
- **Edits are lighter:** the ~10% that do need refinement only require a SAM
  click, not lasso tracing — much faster per-pot.
- **Failures:** a handful of auto_pass failures, almost all "bad pots"
  (multi-pot images that shouldn't be in the dataset). One unexplained
  comprehensive failure on a single pot.
- **Conclusion:** the retrained model is ready for production use. The old
  `deeplabv3plus_pottery.pth.tar` can be retired in favour of
  `retrain_checkpoints/best.pth.tar`.

**Bugfix during test:** `cv2.COLOR_RGB2RGB` does not exist — the spurious
`cv2.cvtColor` call in `deeplab_mask()` (Cell 5) was removed. Input from PIL is
already RGB; no colour conversion needed.

## Time + resources

- **Colab T4, batch=8, 640², amp:** ~14–15 min/epoch → 25 epochs ≈ 6h.
  Overnight-safe. (batch=16 OOMs — DeepLab's decoder bilinear upsample to 640²
  tries to allocate ~6 GB and exceeds T4's 16 GB headroom.)
- **A100 (Colab Pro+):** ~2–3 min/epoch → ~1.5h.
- Data staging from Drive FUSE to `/content/` SSD takes ~5–15 min (32 threads,
  one-off).
- Checkpoints to Drive every 3 epochs + best — resilient to Colab disconnects.

## File locations at a glance

| Purpose | Path |
| --- | --- |
| Inference notebook | `~/Documents/Global-Pot-Project/segmentation_related/segmentation_2.0.ipynb` |
| Retrain notebook | `~/Documents/Global-Pot-Project/segmentation_related/deeplab_retrain.ipynb` |
| This doc | `~/Documents/Global-Pot-Project/segmentation_related/deeplab_retrain.md` |
| Model code (shared) | `GPP segmentation/Colab Notebooks/DeepLabV3Plus.py` |
| Starting weights | `GPP segmentation/deeplabv3plus_pottery.pth.tar` |
| Retrained weights | `GPP segmentation/retrain_checkpoints/best.pth.tar` |
| Training images | `GPP segmentation/labelled_images/` |
| Training masks | `GPP segmentation/labelled_masks/` |
| Retrain outputs | `GPP segmentation/retrain_checkpoints/` (best.pth.tar, epoch_NNN.pth.tar, history.json) |
| Pipeline manifest | `GPP segmentation/originals_manifest.csv` |
| Pipeline output | `GPP profiling staging/segmentation_output/` |
| Held-out test list | `~/Documents/Global-Pot-Project/segmentation_related/held_out_test_100.txt` |
| Retrained masks | `.../segmentation_output/masks_retrained/` |
| Retrained overlays | `.../segmentation_output/mask_overlays_retrained/` |
| Training-set-2 staging | `.../segmentation_output/masks/labelled_masks_2/` + `.../mask_overlays/labelled_overlays_2/` |
