"""Colab cell: regenerate missing bj_ overlays from saved masks + OneDrive originals.

Paste this as a new cell in segmentation_2.0.ipynb AFTER Cell 1 (paths + rclone).
Requires: rclone configured, Drive mounted. No DeepLab / rembg needed.
"""

import os, subprocess, time
import numpy as np
from PIL import Image
from skimage import measure as sk_measure
import pandas as pd

PREFIX          = 'bj_'
MASKS_DIR       = '/content/drive/MyDrive/GPP profiling staging/segmentation_output/masks'
OVERLAYS_DIR    = '/content/drive/MyDrive/GPP profiling staging/segmentation_output/mask_overlays'
STATUS_CSV      = '/content/drive/MyDrive/GPP profiling staging/segmentation_output/segmentation_status.csv'
ONEDRIVE_REMOTE = 'onedrive:Global Pot Project  Master/images/originals'
TMP_DIR         = '/tmp/gpp_seg_overlay'
os.makedirs(TMP_DIR, exist_ok=True)

# auto_pass map from status CSV
df = pd.read_csv(STATUS_CSV, low_memory=False)
pass_map = dict(zip(df.loc[df['gpp_no'].str.startswith(PREFIX), 'gpp_no'],
                    df.loc[df['gpp_no'].str.startswith(PREFIX), 'auto_pass'].astype(str) == 'True'))
print(f'Status rows for {PREFIX}: {len(pass_map)}')

mask_files = sorted(f for f in os.listdir(MASKS_DIR) if f.startswith(PREFIX) and f.endswith('.png'))
print(f'Mask files for {PREFIX}: {len(mask_files)}')

done = {os.path.splitext(f)[0] for f in os.listdir(OVERLAYS_DIR)
        if f.startswith(PREFIX) and f.endswith('.jpg')}
todo = [f for f in mask_files if os.path.splitext(f)[0] not in done]
print(f'Overlays to generate: {len(todo)}')


def render_overlay(img_np, mask, auto_pass):
    ov = img_np.copy().astype(np.float32)
    if auto_pass:
        ov[mask, 0] *= 0.6
        ov[mask, 1] = np.clip(ov[mask, 1] * 0.6 + 255 * 0.4, 0, 255)
        ov[mask, 2] *= 0.6
    else:
        ov[mask, 0] = np.clip(ov[mask, 0] * 0.5 + 255 * 0.5, 0, 255)
        ov[mask, 1] *= 0.5
        ov[mask, 2] *= 0.5
    return ov.astype(np.uint8)


def compute_auto_pass(mask):
    cov = float(mask.sum()) / float(mask.size)
    n = int(sk_measure.label(mask.astype(np.uint8)).max())
    return (0.05 <= cov <= 0.92) and (n <= 3)


written = missing = errors = 0
t0 = time.time()
for i, fname in enumerate(todo, 1):
    gpp_no = os.path.splitext(fname)[0]
    img_path = f'{TMP_DIR}/{gpp_no}.jpg'

    if not os.path.exists(img_path):
        r = subprocess.run(
            ['rclone', 'copy', f'{ONEDRIVE_REMOTE}/{gpp_no}.jpg', TMP_DIR],
            capture_output=True, text=True)
        if r.returncode != 0 or not os.path.exists(img_path):
            missing += 1
            continue

    try:
        img_np = np.array(Image.open(img_path).convert('RGB'))
        mask_png = np.array(Image.open(f'{MASKS_DIR}/{fname}').convert('L'))
        mask = mask_png < 128
        if img_np.shape[:2] != mask.shape:
            mask = np.array(Image.fromarray(mask.astype(np.uint8) * 255).resize(
                (img_np.shape[1], img_np.shape[0]), Image.NEAREST)) > 127

        auto_pass = pass_map.get(gpp_no)
        if auto_pass is None:
            auto_pass = compute_auto_pass(mask)

        overlay = render_overlay(img_np, mask, auto_pass)
        Image.fromarray(overlay).save(f'{OVERLAYS_DIR}/{gpp_no}.jpg', quality=90)
        written += 1
    except Exception as e:
        errors += 1
        print(f'  ERROR {gpp_no}: {e}')

    os.remove(img_path) if os.path.exists(img_path) else None

    if i % 250 == 0:
        rate = i / (time.time() - t0)
        eta = (len(todo) - i) / rate / 60
        print(f'  [{i}/{len(todo)}] written={written} missing={missing} errors={errors} '
              f'({rate:.1f}/s, ETA {eta:.0f}min)')

print(f'\nDone. written={written} missing_original={missing} errors={errors} '
      f'elapsed={(time.time()-t0)/60:.1f}min')
