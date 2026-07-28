"""
pipeline_helpers.py — helper functions for the GPP profiling pipeline.

Copy this file to Google Drive at:
  MyDrive/GPP segmentation/pipeline_helpers.py

It is loaded by profiling_pipeline.ipynb at runtime.
"""

import io
import csv
import numpy as np
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
from skimage import measure as sk_measure
import albumentations as A
from albumentations.pytorch import ToTensorV2
import torch
from rembg import remove as rembg_remove


# ── Padding ───────────────────────────────────────────────────────────────────

def pad_to_square(img_np):
    """Pad image to square using edge-averaged colours, matching training preprocessing.

    Portrait  (W < H): pad left/right using mean RGB of outermost 1% of columns.
    Landscape (W > H): pad top/bottom using mean RGB of outermost 1% of rows.
    Returns (padded_np, pad_top, pad_left).
    """
    h, w = img_np.shape[:2]
    if w == h:
        return img_np, 0, 0

    img_f = img_np.astype(np.float32)

    if w < h:
        pad_left  = (h - w) // 2
        pad_right = (h - w) - pad_left
        n_cols = max(1, int(round(0.01 * w)))
        left_color  = img_f[:, :n_cols,  :].mean(axis=1, keepdims=True)
        right_color = img_f[:, -n_cols:, :].mean(axis=1, keepdims=True)
        left_pad  = np.repeat(left_color,  pad_left,  axis=1)
        right_pad = np.repeat(right_color, pad_right, axis=1)
        padded = np.concatenate([left_pad, img_f, right_pad], axis=1)
        pad_top = 0
    else:
        pad_top    = (w - h) // 2
        pad_bottom = (w - h) - pad_top
        n_rows = max(1, int(round(0.01 * h)))
        top_color    = img_f[:n_rows,  :, :].mean(axis=0, keepdims=True)
        bottom_color = img_f[-n_rows:, :, :].mean(axis=0, keepdims=True)
        top_pad    = np.repeat(top_color,    pad_top,    axis=0)
        bottom_pad = np.repeat(bottom_color, pad_bottom, axis=0)
        padded = np.concatenate([top_pad, img_f, bottom_pad], axis=0)
        pad_left = 0

    padded = np.clip(padded, 0, 255).astype(img_np.dtype)
    return padded, pad_top, pad_left


# ── Background removal ────────────────────────────────────────────────────────

def apply_background_removal(img_np):
    """Use rembg to remove background.
    Returns (white-background RGB image, boolean alpha mask).
    """
    pil = Image.fromarray(img_np)
    buf = io.BytesIO()
    pil.save(buf, format='PNG')
    out_bytes = rembg_remove(buf.getvalue())
    rgba = Image.open(io.BytesIO(out_bytes)).convert('RGBA')
    white = Image.new('RGB', rgba.size, (255, 255, 255))
    white.paste(rgba, mask=rgba.split()[3])
    alpha_mask = np.array(rgba.split()[3]) > 127
    return np.array(white), alpha_mask


# ── Segmentation ──────────────────────────────────────────────────────────────

def run_segmentation(img_np, model, device):
    """Pad to square → resize to 512 → segment → unpad. Returns bool mask (H,W)."""
    orig_h, orig_w = img_np.shape[:2]
    padded, pad_top, pad_left = pad_to_square(img_np)
    pad_h, pad_w = padded.shape[:2]

    transform = A.Compose([
        A.Resize(512, 512),
        A.Normalize(mean=(0.485, 0.456, 0.406), std=(0.229, 0.224, 0.225)),
        ToTensorV2(),
    ])
    tensor = transform(image=padded)['image'].unsqueeze(0).to(device)

    with torch.no_grad():
        output = model(tensor)
        if isinstance(output, dict):
            output = output['out']
        prob = torch.sigmoid(output).squeeze().cpu().numpy()

    mask_sq = np.array(
        Image.fromarray((prob * 255).astype(np.uint8)).resize((pad_w, pad_h), Image.NEAREST)
    ) > 127
    mask = mask_sq[pad_top:pad_top+orig_h, pad_left:pad_left+orig_w]
    return mask


# ── Mask metrics ──────────────────────────────────────────────────────────────

def mask_coverage(mask):
    return float(mask.sum()) / float(mask.size)


def mask_n_components(mask):
    labeled = sk_measure.label(mask.astype(np.uint8))
    return int(labeled.max())


def apply_mask(img_np, mask):
    """Convert masked region to grayscale; set background to white for binarize()."""
    gray = np.mean(img_np.astype(np.float32) / 255.0, axis=2)
    masked = gray * mask.astype(np.float32)
    masked[~mask] = 1.0
    return masked


# ── Curvature ─────────────────────────────────────────────────────────────────

def contour_curvature_score(x1, y1, x2, y2, reparam_fn, get_curvature_fn, n=500):
    x1r, y1r = reparam_fn(x1, y1, n)
    x2r, y2r = reparam_fn(x2, y2, n)
    c1 = float(np.sum(get_curvature_fn(x1r, y1r)))
    c2 = float(np.sum(get_curvature_fn(x2r, y2r)))
    return min(c1, c2)


# ── QC rendering ──────────────────────────────────────────────────────────────

def render_qc_jpg(img_np, x_profile, y_profile, label, pass_fail, out_path):
    pil_img = Image.fromarray(img_np).convert('RGB')
    draw = ImageDraw.Draw(pil_img)
    if x_profile is not None and len(x_profile) > 1:
        pts = list(zip(x_profile, y_profile))
        draw.line(pts, fill=(0, 200, 0) if pass_fail == 'pass' else (255, 80, 80), width=2)
    text_color = (0, 180, 0) if pass_fail == 'pass' else (220, 0, 0)
    try:
        font = ImageFont.truetype('/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf', 18)
    except Exception:
        font = ImageFont.load_default()
    draw.rectangle([0, 0, len(label) * 11 + 8, 26], fill=(0, 0, 0, 180))
    draw.text((4, 4), label, fill=text_color, font=font)
    pil_img.save(out_path, quality=90)


# ── Profile I/O ───────────────────────────────────────────────────────────────

def save_raw_csv(gpp_no, xr, yr, out_path):
    with open(out_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['gpp_no', 'x', 'y', 'point_order'])
        for i, (xi, yi) in enumerate(zip(xr, yr), start=1):
            writer.writerow([gpp_no, xi, yi, i])


def render_mask_overlay(img_np, mask, out_path):
    """Save original image overlaid with mask in 50% red."""
    overlay = img_np.copy().astype(np.float32)
    overlay[mask, 0] = np.clip(overlay[mask, 0] * 0.5 + 255 * 0.5, 0, 255)
    overlay[mask, 1] = overlay[mask, 1] * 0.5
    overlay[mask, 2] = overlay[mask, 2] * 0.5
    Image.fromarray(overlay.astype(np.uint8)).save(out_path, quality=90)


def save_final_csv(gpp_no, x_final, y_final, out_path):
    with open(out_path, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['gpp_no', 'x', 'y', 'point_order'])
        for i, (xi, yi) in enumerate(zip(x_final, y_final), start=1):
            writer.writerow([gpp_no, xi, yi, i])
