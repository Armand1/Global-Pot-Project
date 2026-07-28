#!/usr/bin/env python3
"""
review_masks_SAM_retrained.py — Visual QC review of RE-SEGMENTED masks
produced by the retrained DeepLabV3+ model.

Identical to review_masks_SAM.py except:
  * Reads overlays from `mask_overlays_retrained/` and masks from
    `masks_retrained/` (see OVERLAYS_SUBDIR / MASKS_SUBDIR below).
  * Reads `segmentation_status_retrained.csv` for method / coverage /
    components metadata.
  * Uses a separate decisions file (`mask_review_retrained.json`) so
    unfinalized decisions from the previous review pass don't bleed in.
  * Appends to the unified `mask_edits.json` edit log — overwrites of
    earlier entries are expected and fine (we want the final state).
  * Does NOT skip pots whose manifest `mask_status` is already set —
    every resegmented pot almost certainly has a stale status from the
    prior review pass, and we want to review them all again.
  * OneDrive kept-mask push target is unchanged — retrained keeps
    overwrite the authoritative `images/derived/segmented/` store.

Extends review_masks.py: all original keep/reject/fix/bad/rotate behaviours
are retained. Adds Add/Subtract edit modes so you can correct a flawed mask
with one or two clicks.

Edit controls (in addition to the originals):
    A         = SAM add region mode
    S         = SAM subtract region mode
    L         = Lasso add region (freehand polygon; click vertices)
    shift+L   = Lasso subtract region
    click     = positive SAM point / lasso vertex
    shift+click = negative SAM point (SAM mode only)
    U         = undo last click / vertex
    Enter     = commit edit (overwrites mask + overlay)
    Esc       = cancel edit

Committed edits rewrite masks_retrained/{gpp_no}.png and
mask_overlays_retrained/{gpp_no}.jpg and are logged to mask_edits.json
so you can track hand-corrected pots for future retraining.

Usage:
    python3 segmentation_related/review_masks_SAM_retrained.py [--batch-size N]

Prereqs:
    pip install torch torchvision mobile-sam opencv-python
    Download MobileSAM weights (~40MB) to the path in SAM_CHECKPOINT below.
"""

import argparse
import base64
import csv
import datetime
import io
import json
import os
import random
import subprocess
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import numpy as np
from PIL import Image, ImageDraw

# ── Configured paths ─────────────────────────────────────────────────────────

HOME = Path.home()

GDRIVE_SEG_OUTPUT = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
                     / 'My Drive/GPP profiling staging/segmentation_output')

REPO_ROOT = HOME / 'Documents/Global-Pot-Project'
MANIFEST_PATH = REPO_ROOT / 'main_data/originals_manifest.csv'

ONEDRIVE_ROOT = (HOME / 'Library/CloudStorage/OneDrive-ImperialCollegeLondon'
                 / 'Global Pot Project  Master')
ORIGINALS_DIR = ONEDRIVE_ROOT / 'images/originals'

SAM_CHECKPOINT = REPO_ROOT / 'segmentation_related/mobile_sam.pt'

RCLONE_GDRIVE_MANIFEST = 'gdrive:GPP segmentation/originals_manifest.csv'
RCLONE_ONEDRIVE_MASKS = 'onedrive:Global Pot Project  Master/images/derived/segmented'

# ── Retrained-pass subpaths inside GDRIVE_SEG_OUTPUT ────────────────────────
OVERLAYS_SUBDIR   = 'mask_overlays_retrained'
MASKS_SUBDIR      = 'masks_retrained'
STATUS_CSV_NAME   = 'segmentation_status_retrained.csv'
DECISIONS_FNAME   = 'mask_review_retrained.json'   # fresh — don't reuse old pass
EDIT_LOG_FNAME    = 'mask_edits.json'              # unified across passes

# Watermark: any manifest mask_date >= this is assumed to be a retrained-pass
# decision and will be skipped by build_full_index. Earliest retrained overlay
# mtime is 2026-04-16, so anything on/after that date is post-retrain.
RETRAINED_PASS_START = '2026-04-16'

# ── Default batch size — edit this to change the default ────────────────────
DEFAULT_BATCH_SIZE = 500
# ── Globals ──────────────────────────────────────────────────────────────────

FOLDER = None
ALL_POTS = []
POTS = []
BATCH_SIZE = DEFAULT_BATCH_SIZE
BATCH_OFFSET = 0
DECISIONS = {}
DECISIONS_FILE = None
IMG_HEIGHT = 600
EDIT_LOG_FILE = None

# SAM state
SAM_PREDICTOR = None
SAM_DEVICE = None
SAM_CURRENT_GPP = None   # which gpp_no is currently encoded into the predictor
SAM_LAST_PREDICTION = None  # (gpp_no, points_tuple, labels_tuple, mask) — cached for commit reuse


def _free_device_cache():
    """Release any cached allocator blocks so MPS doesn't fragment over a long session."""
    if SAM_DEVICE != 'mps':
        return
    try:
        import torch
        torch.mps.empty_cache()
    except Exception:
        pass


# ── SAM loading + inference ──────────────────────────────────────────────────

def load_sam():
    """Load MobileSAM and keep it warm in module globals."""
    global SAM_PREDICTOR, SAM_DEVICE
    if not SAM_CHECKPOINT.is_file():
        print(f'ERROR: MobileSAM checkpoint not found at {SAM_CHECKPOINT}')
        print('Download from https://github.com/ChaoningZhang/MobileSAM/raw/master/weights/mobile_sam.pt')
        return False
    try:
        import torch
        from mobile_sam import sam_model_registry, SamPredictor
    except ImportError as e:
        print(f'ERROR: {e}')
        print('Install with: pip install torch torchvision mobile-sam')
        return False

    device = 'mps' if torch.backends.mps.is_available() else 'cpu'
    SAM_DEVICE = device
    print(f'Loading MobileSAM on {device}...')
    t0 = time.time()
    sam = sam_model_registry['vit_t'](checkpoint=str(SAM_CHECKPOINT))
    sam.to(device=device)
    sam.eval()
    SAM_PREDICTOR = SamPredictor(sam)
    print(f'  SAM ready ({time.time() - t0:.1f}s)')
    return True


def ensure_sam_image(gpp_no: str):
    """Make sure the SAM predictor has this pot's original image encoded.
    No-op if already current."""
    global SAM_CURRENT_GPP
    if SAM_CURRENT_GPP == gpp_no:
        return True
    orig_path = ORIGINALS_DIR / f'{gpp_no}.jpg'
    if not orig_path.is_file():
        return False
    img = np.array(Image.open(orig_path).convert('RGB'))
    _free_device_cache()
    t0 = time.time()
    SAM_PREDICTOR.set_image(img)
    SAM_CURRENT_GPP = gpp_no
    _free_device_cache()
    print(f'  SAM encoded {gpp_no} ({img.shape[1]}x{img.shape[0]}, {time.time()-t0:.2f}s)')
    return True


def sam_predict(points, labels):
    """Run SAM predict. Returns bool mask HxW or None."""
    if not points:
        return None
    masks, scores, _ = SAM_PREDICTOR.predict(
        point_coords=np.array(points, dtype=np.float32),
        point_labels=np.array(labels, dtype=np.int32),
        multimask_output=False,
    )
    _free_device_cache()
    return masks[0]


def _pred_key(gpp_no, points, labels):
    return (gpp_no,
            tuple((float(x), float(y)) for x, y in points),
            tuple(int(l) for l in labels))


def sam_predict_cached(gpp_no, points, labels):
    """Like sam_predict, but reuses the last result if inputs match."""
    global SAM_LAST_PREDICTION
    if not points:
        return None
    key = _pred_key(gpp_no, points, labels)
    if SAM_LAST_PREDICTION is not None and SAM_LAST_PREDICTION[0] == key:
        return SAM_LAST_PREDICTION[1]
    mask = sam_predict(points, labels)
    if mask is not None:
        SAM_LAST_PREDICTION = (key, mask)
    return mask


def preview_data_uri(mask_bool: np.ndarray, mode: str) -> str:
    """Render the mask as an RGBA PNG and return as data URI."""
    h, w = mask_bool.shape
    rgba = np.zeros((h, w, 4), dtype=np.uint8)
    if mode == 'add':
        rgba[mask_bool] = [255, 230, 0, 150]
    else:
        rgba[mask_bool] = [255, 60, 60, 170]
    buf = io.BytesIO()
    Image.fromarray(rgba, 'RGBA').save(buf, 'PNG')
    return 'data:image/png;base64,' + base64.b64encode(buf.getvalue()).decode()


# ── Mask + overlay I/O ───────────────────────────────────────────────────────

def regenerate_overlay(gpp_no: str, mask_arr: np.ndarray):
    """Rewrite mask_overlays/{gpp_no}.jpg using the current original + mask."""
    orig_path = ORIGINALS_DIR / f'{gpp_no}.jpg'
    ovl_path = FOLDER / OVERLAYS_SUBDIR / f'{gpp_no}.jpg'
    orig = np.array(Image.open(orig_path).convert('RGB'))
    if mask_arr.shape != orig.shape[:2]:
        mask_img = Image.fromarray(mask_arr, 'L').resize(
            (orig.shape[1], orig.shape[0]), Image.NEAREST)
        mask_arr = np.array(mask_img)
    pot = (mask_arr == 0)[..., None]
    tint = np.array([80, 230, 80], dtype=np.uint8)
    alpha = 0.55
    blended = np.where(pot, (orig * (1 - alpha) + tint * alpha).astype(np.uint8), orig)
    Image.fromarray(blended).save(ovl_path, quality=92)


def commit_edit(gpp_no: str, mode: str, mask_bool: np.ndarray, tool: str = 'sam'):
    """Combine an edit mask with the current mask and write new mask + overlay."""
    mask_path = FOLDER / MASKS_SUBDIR / f'{gpp_no}.png'
    current = np.array(Image.open(mask_path).convert('L'))
    if mask_bool.shape != current.shape:
        mask_bool = np.array(
            Image.fromarray(mask_bool.astype(np.uint8) * 255).resize(
                (current.shape[1], current.shape[0]), Image.NEAREST)
        ).astype(bool)
    new = current.copy()
    if mode == 'add':
        new[mask_bool] = 0      # pot
    else:
        new[mask_bool] = 255    # background
    Image.fromarray(new, 'L').save(mask_path)
    regenerate_overlay(gpp_no, new)
    log_edit(gpp_no, mode, tool=tool)


def rasterize_polygon(points, width: int, height: int) -> np.ndarray:
    """Rasterize a polygon (list of [x,y] in image coords) to a bool mask."""
    img = Image.new('L', (width, height), 0)
    if len(points) >= 3:
        ImageDraw.Draw(img).polygon(
            [(int(round(x)), int(round(y))) for x, y in points], fill=255)
    return np.array(img) > 0


def log_edit(gpp_no: str, mode: str, tool: str = 'sam'):
    log = {}
    if EDIT_LOG_FILE.exists():
        try:
            with open(EDIT_LOG_FILE) as f:
                log = json.load(f)
        except json.JSONDecodeError:
            log = {}
    entry = log.get(gpp_no, {'edits': []})
    entry['edits'].append({
        'mode': mode,
        'tool': tool,
        'when': datetime.datetime.now().isoformat(timespec='seconds'),
    })
    entry['last_edit'] = entry['edits'][-1]['when']
    log[gpp_no] = entry
    with open(EDIT_LOG_FILE, 'w') as f:
        json.dump(log, f, indent=2)


# ── Index ────────────────────────────────────────────────────────────────────

def build_full_index(folder: Path, collection: str = None,
                     sample_file: str = None, seed: int = None) -> list:
    sample_set = None
    if sample_file:
        sample_set = set()
        with open(sample_file, newline='') as f:
            for row in csv.DictReader(f):
                if row.get('sample', '0') == '1':
                    sample_set.add(row['gpp_no'])
        print(f'  Sample filter: {len(sample_set)} gpp_nos from {sample_file}')
    status_csv = folder / STATUS_CSV_NAME
    overlays_dir = folder / OVERLAYS_SUBDIR
    pots = []

    # Retrained pass: skip pots already reviewed in THIS pass (identified by
    # manifest mask_date >= RETRAINED_PASS_START). Pre-retrain statuses are
    # still ignored, so stale pre-retrain decisions get re-reviewed.
    retrained_decided = set()
    if MANIFEST_PATH.exists():
        with open(MANIFEST_PATH, newline='') as f:
            for row in csv.DictReader(f):
                gpp_no = row.get('gpp_no', '')
                mask_date = row.get('mask_date', '')
                if gpp_no and mask_date and mask_date >= RETRAINED_PASS_START:
                    retrained_decided.add(gpp_no)

    status_lookup = {}
    if status_csv.exists():
        with open(status_csv, newline='') as f:
            for row in csv.DictReader(f):
                status_lookup[row['gpp_no']] = row

    n_skipped_retrained = 0
    if overlays_dir.is_dir():
        # When a sample_set is provided, look up files directly instead of
        # globbing the entire directory (avoids GDrive FUSE listdir hang).
        if sample_set is not None:
            jpg_iter = (overlays_dir / f'{g}.jpg' for g in sample_set)
            jpg_iter = (j for j in jpg_iter if j.exists())
        else:
            jpg_iter = overlays_dir.glob('*.jpg')
        for jpg in jpg_iter:
            gpp_no = jpg.stem
            if collection and not gpp_no.startswith(collection):
                continue
            if gpp_no in retrained_decided:
                n_skipped_retrained += 1
                continue
            row = status_lookup.get(gpp_no)
            if row:
                try:
                    cov = float(row.get('mask_coverage', 0) or 0)
                except ValueError:
                    cov = 0.0
                try:
                    comp = int(row.get('mask_n_components', 0) or 0)
                except ValueError:
                    comp = 0
                auto_pass = str(row.get('auto_pass', '')).lower() in ('true', '1', 'yes')
                pots.append({
                    'gpp_no': gpp_no,
                    'overlay': jpg,
                    'seg_method': row.get('seg_method', '?'),
                    'mask_coverage': cov,
                    'mask_n_components': comp,
                    'auto_pass': auto_pass,
                    'error': row.get('error', ''),
                    '_mtime': jpg.stat().st_mtime,
                })
            else:
                pots.append({
                    'gpp_no': gpp_no,
                    'overlay': jpg,
                    'seg_method': '?',
                    'mask_coverage': 0.0,
                    'mask_n_components': 0,
                    'auto_pass': True,
                    'error': '',
                    '_mtime': jpg.stat().st_mtime,
                })

    rng = random.Random(seed)
    rng.shuffle(pots)
    n_with_status = sum(1 for p in pots if p['seg_method'] != '?')
    coll_msg = f' (collection: {collection})' if collection else ''
    seed_msg = f', seed={seed}' if seed is not None else ''
    print(f'  {len(pots)} overlays to review{coll_msg}'
          f' ({n_with_status} with status CSV data;'
          f' skipped {n_skipped_retrained} already decided this pass'
          f' (mask_date >= {RETRAINED_PASS_START});'
          f' pre-retrain statuses are ignored; randomized order{seed_msg})')
    return pots


def load_batch():
    global POTS, BATCH_OFFSET
    remaining = [p for p in ALL_POTS if p['gpp_no'] not in DECISIONS]
    POTS[:] = remaining[:BATCH_SIZE]
    BATCH_OFFSET = 0
    return len(remaining)


# ── Persistence ──────────────────────────────────────────────────────────────

def load_decisions():
    if DECISIONS_FILE.exists():
        with open(DECISIONS_FILE) as f:
            return json.load(f)
    return {}

def save_decisions():
    with open(DECISIONS_FILE, 'w') as f:
        json.dump(DECISIONS, f, indent=2)


# ── Manifest update + sync ──────────────────────────────────────────────────

def approve_to_manifest():
    if not MANIFEST_PATH.exists():
        return False, 'Manifest not found'

    today = datetime.date.today().isoformat()
    steps = []

    with open(MANIFEST_PATH, newline='') as f:
        reader = csv.DictReader(f)
        fieldnames = list(reader.fieldnames)
        rows = list(reader)

    if 'mask_status' not in fieldnames:
        fieldnames.append('mask_status')
    if 'mask_date' not in fieldnames:
        fieldnames.append('mask_date')

    gpp_idx = {}
    for i, row in enumerate(rows):
        gpp_no = row.get('gpp_no', '')
        if gpp_no:
            gpp_idx[gpp_no] = i

    n_updated = 0
    for gpp_no, decision in DECISIONS.items():
        if gpp_no in gpp_idx:
            rows[gpp_idx[gpp_no]]['mask_status'] = decision
            rows[gpp_idx[gpp_no]]['mask_date'] = today
            n_updated += 1

    with open(MANIFEST_PATH, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    steps.append(f'{n_updated} pots written to manifest')

    r = subprocess.run(
        ['rclone', 'copyto', str(MANIFEST_PATH), RCLONE_GDRIVE_MANIFEST],
        capture_output=True, text=True, timeout=120)
    if r.returncode == 0:
        steps.append('manifest pushed to Google Drive')
    else:
        steps.append(f'Google Drive push FAILED: {r.stderr.strip()[:80]}')

    masks_dir = FOLDER / MASKS_SUBDIR
    kept = [gpp_no for gpp_no, d in DECISIONS.items() if d == 'keep']
    if kept and masks_dir.is_dir():
        filter_file = FOLDER / '_rclone_kept_filter.txt'
        with open(filter_file, 'w') as f:
            for gpp_no in kept:
                f.write(f'+ {gpp_no}.png\n')
            f.write('- *\n')
        r = subprocess.run(
            ['rclone', 'copy', str(masks_dir), RCLONE_ONEDRIVE_MASKS,
             '--filter-from', str(filter_file)],
            capture_output=True, text=True, timeout=600)
        filter_file.unlink(missing_ok=True)
        if r.returncode == 0:
            steps.append(f'{len(kept)} masks pushed to OneDrive')
        else:
            steps.append(f'OneDrive push FAILED: {r.stderr.strip()[:80]}')
    else:
        steps.append('no kept masks to push')

    approved_set = set(DECISIONS.keys())
    ALL_POTS[:] = [p for p in ALL_POTS if p['gpp_no'] not in approved_set]
    save_decisions()

    return True, ' | '.join(steps)


# ── Rotation ─────────────────────────────────────────────────────────────────

def rotate_pot_images(gpp_no: str, angle: float) -> tuple:
    masks_dir = FOLDER / MASKS_SUBDIR
    overlays_dir = FOLDER / OVERLAYS_SUBDIR
    mask_path = masks_dir / f'{gpp_no}.png'
    overlay_path = overlays_dir / f'{gpp_no}.jpg'
    rotated = []
    if mask_path.is_file():
        img = Image.open(mask_path)
        img = img.rotate(angle, resample=Image.BICUBIC, expand=True, fillcolor=255)
        img.save(mask_path)
        rotated.append('mask')
    if overlay_path.is_file():
        img = Image.open(overlay_path)
        img = img.rotate(angle, resample=Image.BICUBIC, expand=True, fillcolor=(0, 0, 0))
        img.save(overlay_path, quality=95)
        rotated.append('overlay')
    # Invalidate SAM cache if we rotate
    global SAM_CURRENT_GPP
    if SAM_CURRENT_GPP == gpp_no:
        SAM_CURRENT_GPP = None
    if not rotated:
        return False, f'No files found for {gpp_no}'
    return True, f'Rotated {", ".join(rotated)} by {angle}°'


# ── Renderer ─────────────────────────────────────────────────────────────────

DECISION_LABELS = {
    'keep': ('kept', '#28a745'),
    'reject_mask': ('mask rejected', '#dc3545'),
    'fix_pot': ('fix pot', '#e68a00'),
    'bad_pot': ('bad pot', '#6c757d'),
}

BTN = ("display:inline-block;padding:8px 16px;color:white;text-decoration:none;"
       "border-radius:4px;font-size:14px;cursor:pointer;border:none;")

def render_pot(idx: int) -> str:
    total = len(POTS)
    total_remaining = len([p for p in ALL_POTS if p['gpp_no'] not in DECISIONS])
    counts = {}
    for v in DECISIONS.values():
        counts[v] = counts.get(v, 0) + 1
    n_decided = sum(counts.values())

    if idx >= total:
        return f'''<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Mask Review — Batch Done</title>
  <style>body{{font-family:sans-serif;margin:40px;background:#f8f8f8}}</style>
</head>
<body>
  <h2>Batch complete.</h2>
  <p>
    <strong>{n_decided}</strong> pots reviewed this session
    ({total_remaining} still unreviewd).
  </p>
  <p>
    <strong style="color:#28a745">{counts.get("keep",0)}</strong> kept &nbsp;|&nbsp;
    <strong style="color:#dc3545">{counts.get("reject_mask",0)}</strong> mask rejected &nbsp;|&nbsp;
    <strong style="color:#e68a00">{counts.get("fix_pot",0)}</strong> fix pot &nbsp;|&nbsp;
    <strong style="color:#6c757d">{counts.get("bad_pot",0)}</strong> bad pot
  </p>
  <p>Decisions saved to <code>{DECISIONS_FILE}</code></p>
  <hr style="margin:30px 0">
  <div style="display:flex;gap:16px;flex-wrap:wrap">
    <button onclick="approve()" style="{BTN}background:#28a745;font-size:18px;padding:12px 32px">
      Approve — write to manifest and sync
    </button>
    <button onclick="nextBatch()" style="{BTN}background:#0066cc;font-size:18px;padding:12px 32px"
      {"" if total_remaining > 0 else "disabled"}>
      Next batch ({min(BATCH_SIZE, total_remaining)} pots)
    </button>
    <button onclick="window.location='/?idx=0'" style="{BTN}background:#888;font-size:18px;padding:12px 32px">
      Go back to start
    </button>
  </div>
  <div id="result" style="margin-top:20px;font-size:16px"></div>
  <script>
    function approve() {{
      document.getElementById('result').innerHTML =
        '<span style="color:#888">Syncing... (manifest to Drive, masks to OneDrive)</span>';
      fetch('/approve', {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{}})}})
        .then(r => r.json()).then(data => {{
          const el = document.getElementById('result');
          if (data.ok) {{
            el.innerHTML = '<span style="color:#28a745;font-weight:bold">&#10003; ' + data.message + '</span>'
              + '<br><br><span style="color:#555">You can now load the next batch or close the tab.</span>';
          }} else {{
            el.innerHTML = '<span style="color:#dc3545;font-weight:bold">&#10007; ' + data.message + '</span>';
          }}
        }});
    }}
    function nextBatch() {{
      fetch('/next-batch', {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{}})}})
        .then(() => window.location = '/?idx=0');
    }}
  </script>
</body>
</html>'''

    pot = POTS[idx]
    gpp_no    = pot['gpp_no']
    auto_pass = pot['auto_pass']
    cov       = pot['mask_coverage']
    comp      = pot['mask_n_components']
    method    = pot['seg_method']

    decision = DECISIONS.get(gpp_no)

    if decision and decision != 'keep':
        border_color = DECISION_LABELS.get(decision, ('', '#888'))[1]
        border_px = 5
    elif auto_pass:
        border_color = '#28a745'
        border_px = 3
    else:
        border_color = '#dc3545'
        border_px = 3

    prev_url = f'/?idx={idx-1}' if idx > 0 else ''
    next_url = f'/?idx={idx+1}'

    if decision:
        label, color = DECISION_LABELS.get(decision, (decision, '#888'))
        status_badge = f'<span style="background:{color};color:white;padding:3px 10px;border-radius:4px;font-size:13px">{label}</span>'
    else:
        bg = '#28a745' if auto_pass else '#dc3545'
        txt = 'auto-pass' if auto_pass else 'auto-fail'
        status_badge = f'<span style="background:{bg};color:white;padding:3px 10px;border-radius:4px;font-size:13px">{txt}</span>'

    undo_btn = (
        '<button onclick="undo()" style="padding:3px 10px;background:#888;color:white;'
        'border:none;border-radius:4px;cursor:pointer;font-size:12px;margin-left:8px">Undo decision</button>'
        if decision else ''
    )

    stats = f'{method} &nbsp;|&nbsp; cov={cov:.3f} &nbsp;|&nbsp; comp={comp}'
    batch_pct = int(100 * (idx + 1) / total) if total else 0

    prev_btn = (
        f'<a href="{prev_url}" style="{BTN}background:#888;">&#8592; Prev</a>'
        if prev_url else
        f'<span style="{BTN}background:#ccc;color:#aaa;">&#8592; Prev</span>'
    )

    # Tag overlay URLs with file mtime so they bust cache after an edit
    overlay_mtime = int(pot['overlay'].stat().st_mtime)
    overlay_url = f"/img?path={pot['overlay']}&v={overlay_mtime}"

    # Preload next few overlays (mtime-tagged to avoid stale cache)
    PRELOAD_AHEAD = 3
    preload_tags = ''.join(
        f'<link rel="preload" as="image" href="/img?path={POTS[j]["overlay"]}&v={int(POTS[j]["overlay"].stat().st_mtime)}">'
        for j in range(idx + 1, min(idx + 1 + PRELOAD_AHEAD, total))
    )

    return f'''<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Mask Review — {gpp_no}</title>
  <style>
    body{{font-family:sans-serif;margin:20px;background:#f8f8f8}}
    #img-wrap{{position:relative;display:inline-block;border:{border_px}px solid {border_color};border-radius:6px;line-height:0}}
    #main-img{{display:block;cursor:crosshair}}
    #preview-img{{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;display:none}}
    #markers{{position:absolute;inset:0;pointer-events:none}}
    .marker{{position:absolute;width:10px;height:10px;border-radius:50%;border:2px solid white;transform:translate(-50%,-50%);box-shadow:0 0 3px rgba(0,0,0,0.9)}}
    .edit-banner{{padding:8px 14px;margin:8px 0;border-radius:4px;font-family:monospace;font-size:13px;font-weight:bold}}
  </style>
  {preload_tags}
</head>
<body>
  <div style="margin-bottom:10px;display:flex;align-items:center;gap:12px">
    <span style="font-size:13px;color:#555">
      batch <strong>{idx+1}/{total}</strong> &nbsp;|&nbsp;
      overall <strong>{n_decided}/{len(ALL_POTS)}</strong> &nbsp;|&nbsp;
      <strong style="color:#28a745">{counts.get("keep",0)}</strong> kept &nbsp;|&nbsp;
      <strong style="color:#dc3545">{counts.get("reject_mask",0)}</strong> rej &nbsp;|&nbsp;
      <strong style="color:#e68a00">{counts.get("fix_pot",0)}</strong> fix &nbsp;|&nbsp;
      <strong style="color:#6c757d">{counts.get("bad_pot",0)}</strong> bad
    </span>
    <div style="flex:1;max-width:300px;background:#ddd;border-radius:4px;height:10px">
      <div style="width:{batch_pct}%;background:#0066cc;border-radius:4px;height:10px"></div>
    </div>
    <span style="font-size:12px;color:#999">{batch_pct}%</span>
  </div>

  <div style="display:flex;align-items:center;gap:10px;margin-bottom:6px;flex-wrap:wrap">
    <span style="font-size:18px;font-weight:bold;font-family:monospace">{gpp_no}</span>
    {status_badge}{undo_btn}
  </div>
  <div style="font-size:13px;color:#555;margin-bottom:10px;font-family:monospace">{stats}</div>

  <div id="edit-banner" class="edit-banner" style="display:none"></div>

  <div style="display:flex;align-items:flex-start;gap:16px">
    <div id="img-wrap">
      <img id="main-img" src="{overlay_url}" height="{IMG_HEIGHT}" alt="{gpp_no}">
      <img id="preview-img" alt="">
      <svg id="lasso-svg" style="position:absolute;inset:0;pointer-events:none"></svg>
      <div id="markers"></div>
    </div>
    <div style="display:flex;flex-direction:column;gap:4px;align-items:stretch;min-width:80px">
      <span style="font-size:12px;color:#888;text-align:center;margin-bottom:2px">Rotate</span>
      <button onclick="rot(90)"  style="{BTN}background:#5b6abf;font-size:12px;padding:4px 8px">+90&deg;</button>
      <button onclick="rot(5)"   style="{BTN}background:#5b6abf;font-size:12px;padding:4px 8px">+5&deg;</button>
      <button onclick="rot(1)"   style="{BTN}background:#5b6abf;font-size:12px;padding:4px 8px">+1&deg;</button>
      <button onclick="rot(-1)"  style="{BTN}background:#5b6abf;font-size:12px;padding:4px 8px">-1&deg;</button>
      <button onclick="rot(-5)"  style="{BTN}background:#5b6abf;font-size:12px;padding:4px 8px">-5&deg;</button>
      <button onclick="rot(-90)" style="{BTN}background:#5b6abf;font-size:12px;padding:4px 8px">-90&deg;</button>
      <span id="rot-status" style="font-size:11px;color:#555;text-align:center;margin-top:4px"></span>
    </div>
  </div>

  <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:12px">
    {prev_btn}
    <button onclick="act('keep')"        style="{BTN}background:#28a745;">Keep &#8594;</button>
    <button onclick="act('reject_mask')" style="{BTN}background:#dc3545;">Reject (R)</button>
    <button onclick="act('fix_pot')"     style="{BTN}background:#e68a00;">Fix pot (F)</button>
    <button onclick="act('bad_pot')"     style="{BTN}background:#6c757d;">Bad pot (B)</button>
    <span style="margin-left:12px;color:#555;font-size:13px">SAM:</span>
    <button onclick="enterMode('add')"      style="{BTN}background:#ffb300;color:#222">+ Add (A)</button>
    <button onclick="enterMode('subtract')" style="{BTN}background:#c62828;">− Subtract (S)</button>
    <span style="margin-left:6px;color:#555;font-size:13px">Lasso:</span>
    <button onclick="enterMode('lasso-add')" style="{BTN}background:#2e7d32;">◯ Add (L)</button>
    <button onclick="enterMode('lasso-sub')" style="{BTN}background:#880e4f;">◯ Sub (⇧L)</button>
  </div>

  <p style="color:#888;font-size:12px;margin-top:18px">
    Keys: &#8594; keep &nbsp;|&nbsp; R reject &nbsp;|&nbsp; F fix &nbsp;|&nbsp; B bad &nbsp;|&nbsp; &#8592; back
    &nbsp;&nbsp;·&nbsp;&nbsp;
    SAM: <strong>A</strong> add · <strong>S</strong> subtract · click / shift-click
    &nbsp;·&nbsp; Lasso: <strong>L</strong> add · <strong>⇧L</strong> subtract · click vertices
    &nbsp;·&nbsp; <strong>U</strong> undo · <strong>Enter</strong> commit · <strong>Esc</strong> cancel
  </p>

  <script>
    const nextUrl = "{next_url}";
    const prevUrl = "{prev_url}";
    const gppNo   = "{gpp_no}";

    let editMode = null;
    let clicks = [];
    let lassoPoints = [];
    const SVG_NS = 'http://www.w3.org/2000/svg';

    const banner = document.getElementById('edit-banner');
    const mainImg = document.getElementById('main-img');
    const previewImg = document.getElementById('preview-img');
    const markers = document.getElementById('markers');
    const lassoSvg = document.getElementById('lasso-svg');

    function setBanner(text, bg) {{
      if (!text) {{ banner.style.display = 'none'; return; }}
      banner.textContent = text;
      banner.style.background = bg;
      banner.style.color = '#222';
      banner.style.display = 'block';
    }}

    function enterMode(mode) {{
      if (mode === 'lasso-add' || mode === 'lasso-sub') {{
        editMode = mode;
        clicks = [];
        lassoPoints = [];
        clearPreview();
        clearMarkers();
        clearLasso();
        syncLassoSize();
        const bg = mode === 'lasso-add' ? '#fff3b0' : '#ffcdd2';
        const label = mode === 'lasso-add' ? 'LASSO ADD' : 'LASSO SUBTRACT';
        setBanner(label + ' — click to drop vertices (≥3) · U=undo · Enter=commit · Esc=cancel', bg);
        return;
      }}
      setBanner('Loading SAM for this pot...', '#eee');
      fetch('/sam-prep', {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{gpp_no: gppNo}})}})
        .then(r => r.json()).then(data => {{
          if (!data.ok) {{
            setBanner('SAM not ready: ' + data.message, '#fdd');
            return;
          }}
          editMode = mode;
          clicks = [];
          lassoPoints = [];
          clearPreview();
          clearMarkers();
          clearLasso();
          const bg = mode === 'add' ? '#fff3b0' : '#ffcdd2';
          setBanner('EDIT: ' + mode.toUpperCase() + ' — click to include, shift-click to exclude · U=undo · Enter=commit · Esc=cancel', bg);
        }});
    }}

    function exitMode() {{
      editMode = null;
      clicks = [];
      lassoPoints = [];
      clearPreview();
      clearMarkers();
      clearLasso();
      setBanner('', '');
    }}

    function clearPreview() {{ previewImg.style.display = 'none'; previewImg.src = ''; }}
    function clearMarkers() {{ markers.innerHTML = ''; }}
    function clearLasso() {{ lassoSvg.innerHTML = ''; }}

    function syncLassoSize() {{
      const w = mainImg.clientWidth, h = mainImg.clientHeight;
      lassoSvg.setAttribute('width', w);
      lassoSvg.setAttribute('height', h);
    }}

    function redrawLasso() {{
      clearLasso();
      if (lassoPoints.length === 0) return;
      syncLassoSize();
      const sx = mainImg.clientWidth / mainImg.naturalWidth;
      const sy = mainImg.clientHeight / mainImg.naturalHeight;
      const pts = lassoPoints.map(p => [p[0]*sx, p[1]*sy]);
      const isAdd = editMode === 'lasso-add';
      const fill = isAdd ? 'rgba(255,230,0,0.35)' : 'rgba(255,60,60,0.40)';
      const stroke = isAdd ? '#b58900' : '#b00020';
      if (pts.length >= 3) {{
        const poly = document.createElementNS(SVG_NS, 'polygon');
        poly.setAttribute('points', pts.map(p => p.join(',')).join(' '));
        poly.setAttribute('fill', fill);
        poly.setAttribute('stroke', stroke);
        poly.setAttribute('stroke-width', '2');
        lassoSvg.appendChild(poly);
      }} else if (pts.length === 2) {{
        const line = document.createElementNS(SVG_NS, 'line');
        line.setAttribute('x1', pts[0][0]); line.setAttribute('y1', pts[0][1]);
        line.setAttribute('x2', pts[1][0]); line.setAttribute('y2', pts[1][1]);
        line.setAttribute('stroke', stroke);
        line.setAttribute('stroke-width', '2');
        lassoSvg.appendChild(line);
      }}
      pts.forEach(p => {{
        const c = document.createElementNS(SVG_NS, 'circle');
        c.setAttribute('cx', p[0]); c.setAttribute('cy', p[1]); c.setAttribute('r', 4);
        c.setAttribute('fill', 'white');
        c.setAttribute('stroke', stroke);
        c.setAttribute('stroke-width', '2');
        lassoSvg.appendChild(c);
      }});
    }}

    function redrawMarkers() {{
      clearMarkers();
      const rect = mainImg.getBoundingClientRect();
      clicks.forEach(c => {{
        const xDisp = c.x * rect.width / mainImg.naturalWidth;
        const yDisp = c.y * rect.height / mainImg.naturalHeight;
        const m = document.createElement('div');
        m.className = 'marker';
        m.style.left = xDisp + 'px';
        m.style.top = yDisp + 'px';
        m.style.background = c.label ? '#00c000' : '#ff2020';
        markers.appendChild(m);
      }});
    }}

    mainImg.addEventListener('click', e => {{
      if (!editMode) return;
      const rect = mainImg.getBoundingClientRect();
      const xDisp = e.clientX - rect.left;
      const yDisp = e.clientY - rect.top;
      const xNat = Math.round(xDisp * mainImg.naturalWidth / rect.width);
      const yNat = Math.round(yDisp * mainImg.naturalHeight / rect.height);
      if (editMode === 'lasso-add' || editMode === 'lasso-sub') {{
        lassoPoints.push([xNat, yNat]);
        redrawLasso();
        return;
      }}
      const label = e.shiftKey ? 0 : 1;
      clicks.push({{x: xNat, y: yNat, label}});
      redrawMarkers();
      predict();
    }});

    function predict() {{
      if (!editMode) return;
      if (clicks.length === 0) {{ clearPreview(); return; }}
      fetch('/sam-predict', {{
        method:'POST', headers:{{'Content-Type':'application/json'}},
        body: JSON.stringify({{
          gpp_no: gppNo, mode: editMode,
          points: clicks.map(c => [c.x, c.y]),
          labels: clicks.map(c => c.label),
        }})
      }}).then(r => r.json()).then(data => {{
        if (data.ok) {{
          previewImg.src = data.data_uri;
          previewImg.style.display = 'block';
        }} else {{
          setBanner('Predict failed: ' + data.message, '#fdd');
        }}
      }});
    }}

    function undoClick() {{
      if (!editMode) return;
      if (editMode === 'lasso-add' || editMode === 'lasso-sub') {{
        if (lassoPoints.length === 0) return;
        lassoPoints.pop();
        redrawLasso();
        return;
      }}
      if (clicks.length === 0) return;
      clicks.pop();
      redrawMarkers();
      if (clicks.length === 0) clearPreview(); else predict();
    }}

    function commitEdit() {{
      if (!editMode) return;
      if (editMode === 'lasso-add' || editMode === 'lasso-sub') {{
        if (lassoPoints.length < 3) {{
          setBanner('Need at least 3 vertices to commit lasso', '#fdd');
          return;
        }}
        setBanner('Committing...', '#ddd');
        const mode = editMode === 'lasso-add' ? 'add' : 'subtract';
        fetch('/lasso-commit', {{
          method:'POST', headers:{{'Content-Type':'application/json'}},
          body: JSON.stringify({{gpp_no: gppNo, mode: mode, points: lassoPoints}})
        }}).then(r => r.json()).then(data => {{
          if (data.ok) {{
            mainImg.src = '/img?path={pot['overlay']}&v=' + Date.now();
            exitMode();
            setBanner('Lasso edit committed — press L/A/S to edit again, or Keep/Reject to move on', '#d1f4d1');
            setTimeout(() => setBanner('', ''), 2500);
          }} else {{
            setBanner('Commit failed: ' + data.message, '#fdd');
          }}
        }});
        return;
      }}
      if (clicks.length === 0) {{ exitMode(); return; }}
      setBanner('Committing...', '#ddd');
      fetch('/sam-commit', {{
        method:'POST', headers:{{'Content-Type':'application/json'}},
        body: JSON.stringify({{
          gpp_no: gppNo, mode: editMode,
          points: clicks.map(c => [c.x, c.y]),
          labels: clicks.map(c => c.label),
        }})
      }}).then(r => r.json()).then(data => {{
        if (data.ok) {{
          mainImg.src = '/img?path={pot['overlay']}&v=' + Date.now();
          exitMode();
          setBanner('Edit committed — press A/S to edit again, or Keep/Reject to move on', '#d1f4d1');
          setTimeout(() => setBanner('', ''), 2500);
        }} else {{
          setBanner('Commit failed: ' + data.message, '#fdd');
        }}
      }});
    }}

    window.addEventListener('resize', () => {{
      if (!editMode) return;
      redrawMarkers();
      redrawLasso();
    }});

    function act(action) {{
      fetch('/decide', {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{gpp_no: gppNo, decision: action}})}})
        .then(() => window.location = nextUrl);
    }}
    function undo() {{
      fetch('/undo', {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{gpp_no: gppNo}})}})
        .then(() => location.reload());
    }}
    function rot(angle) {{
      document.getElementById('rot-status').innerText = 'Rotating...';
      fetch('/rotate', {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{gpp_no: gppNo, angle: angle}})}})
        .then(r => r.json()).then(data => {{
          if (data.ok) {{
            document.getElementById('rot-status').innerText = data.message;
            mainImg.src = '/img?path={pot['overlay']}&v=' + Date.now();
          }} else {{
            document.getElementById('rot-status').innerText = 'Error: ' + data.message;
          }}
        }});
    }}

    document.addEventListener('keydown', e => {{
      if (e.target.tagName === 'INPUT' || e.target.tagName === 'TEXTAREA') return;
      if (editMode) {{
        if (e.key === 'Enter')      {{ e.preventDefault(); commitEdit(); }}
        else if (e.key === 'Escape') exitMode();
        else if (e.key === 'u' || e.key === 'U') undoClick();
        return;
      }}
      if      (e.key === 'ArrowRight')             act('keep');
      else if (e.key === 'ArrowLeft' && prevUrl)   window.location = prevUrl;
      else if (e.key === 'r' || e.key === 'R')     act('reject_mask');
      else if (e.key === 'f' || e.key === 'F')     act('fix_pot');
      else if (e.key === 'b' || e.key === 'B')     act('bad_pot');
      else if (e.key === 'a' || e.key === 'A')     enterMode('add');
      else if (e.key === 's' || e.key === 'S')     enterMode('subtract');
      else if (e.key === 'l')                      enterMode('lasso-add');
      else if (e.key === 'L')                      enterMode('lasso-sub');
    }});
  </script>
</body>
</html>'''


# ── Handler ──────────────────────────────────────────────────────────────────

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args): pass

    def _json(self, obj, status=200):
        resp = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(resp)))
        self.end_headers()
        self.wfile.write(resp)

    def do_GET(self):
        parsed = urlparse(self.path)

        if parsed.path == '/img':
            params = parse_qs(parsed.query)
            path = Path(params.get('path', [''])[0])
            if path.is_file() and path.suffix.lower() in ('.jpg', '.jpeg', '.png'):
                data = path.read_bytes()
                ctype = 'image/png' if path.suffix.lower() == '.png' else 'image/jpeg'
                self.send_response(200)
                self.send_header('Content-Type', ctype)
                self.send_header('Cache-Control', 'no-cache')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send_response(404); self.end_headers()

        elif parsed.path in ('/', ''):
            params = parse_qs(parsed.query)
            if 'idx' in params:
                idx = int(params['idx'][0])
            else:
                decided = set(DECISIONS.keys())
                undecided = [i for i, p in enumerate(POTS) if p['gpp_no'] not in decided]
                idx = undecided[0] if undecided else len(POTS)
            html = render_pot(idx).encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', str(len(html)))
            self.end_headers()
            self.wfile.write(html)
        else:
            self.send_response(404); self.end_headers()

    def do_POST(self):
        length = int(self.headers.get('Content-Length', 0))
        body = json.loads(self.rfile.read(length)) if length else {}

        if self.path == '/decide':
            gpp_no = body.get('gpp_no', '')
            decision = body.get('decision', '')
            if gpp_no and decision in ('keep', 'reject_mask', 'fix_pot', 'bad_pot'):
                DECISIONS[gpp_no] = decision
                save_decisions()
            self._json({'ok': True})

        elif self.path == '/undo':
            gpp_no = body.get('gpp_no', '')
            DECISIONS.pop(gpp_no, None)
            save_decisions()
            self._json({'ok': True})

        elif self.path == '/approve':
            ok, message = approve_to_manifest()
            self._json({'ok': ok, 'message': message})

        elif self.path == '/rotate':
            gpp_no = body.get('gpp_no', '')
            angle = body.get('angle', 0)
            ok, message = rotate_pot_images(gpp_no, angle)
            self._json({'ok': ok, 'message': message})

        elif self.path == '/next-batch':
            n_remaining = load_batch()
            self._json({'ok': True, 'remaining': n_remaining})

        elif self.path == '/sam-prep':
            gpp_no = body.get('gpp_no', '')
            if SAM_PREDICTOR is None:
                self._json({'ok': False, 'message': 'SAM not loaded'}); return
            try:
                ok = ensure_sam_image(gpp_no)
                if not ok:
                    self._json({'ok': False, 'message': f'original not found for {gpp_no}'})
                else:
                    self._json({'ok': True})
            except Exception as e:
                self._json({'ok': False, 'message': str(e)})

        elif self.path == '/sam-predict':
            gpp_no = body.get('gpp_no', '')
            mode = body.get('mode', 'add')
            points = body.get('points', [])
            labels = body.get('labels', [])
            if SAM_PREDICTOR is None:
                self._json({'ok': False, 'message': 'SAM not loaded'}); return
            try:
                ensure_sam_image(gpp_no)
                mask = sam_predict_cached(gpp_no, points, labels)
                if mask is None:
                    self._json({'ok': False, 'message': 'no points'}); return
                uri = preview_data_uri(mask, mode)
                self._json({'ok': True, 'data_uri': uri})
            except Exception as e:
                self._json({'ok': False, 'message': str(e)})

        elif self.path == '/lasso-commit':
            gpp_no = body.get('gpp_no', '')
            mode = body.get('mode', 'add')
            points = body.get('points', [])
            if mode not in ('add', 'subtract'):
                self._json({'ok': False, 'message': 'bad mode'}); return
            if len(points) < 3:
                self._json({'ok': False, 'message': 'need at least 3 vertices'}); return
            try:
                mask_path = FOLDER / MASKS_SUBDIR / f'{gpp_no}.png'
                if not mask_path.is_file():
                    self._json({'ok': False, 'message': f'mask not found for {gpp_no}'}); return
                w, h = Image.open(mask_path).size
                mask_bool = rasterize_polygon(points, w, h)
                if not mask_bool.any():
                    self._json({'ok': False, 'message': 'polygon is empty'}); return
                commit_edit(gpp_no, mode, mask_bool, tool='lasso')
                self._json({'ok': True})
            except Exception as e:
                self._json({'ok': False, 'message': str(e)})

        elif self.path == '/sam-commit':
            gpp_no = body.get('gpp_no', '')
            mode = body.get('mode', 'add')
            points = body.get('points', [])
            labels = body.get('labels', [])
            if SAM_PREDICTOR is None:
                self._json({'ok': False, 'message': 'SAM not loaded'}); return
            try:
                ensure_sam_image(gpp_no)
                mask = sam_predict_cached(gpp_no, points, labels)
                if mask is None:
                    self._json({'ok': False, 'message': 'no points'}); return
                commit_edit(gpp_no, mode, mask)
                self._json({'ok': True})
            except Exception as e:
                self._json({'ok': False, 'message': str(e)})

        else:
            self.send_response(404); self.end_headers()


# ── Main ─────────────────────────────────────────────────────────────────────

def main():
    global FOLDER, ALL_POTS, POTS, BATCH_SIZE, IMG_HEIGHT, DECISIONS, DECISIONS_FILE, EDIT_LOG_FILE

    parser = argparse.ArgumentParser(
        description='Visual QC review of segmentation masks with SAM editing.')
    parser.add_argument('--batch-size', type=int, default=DEFAULT_BATCH_SIZE,
                        help=f'Pots per review batch (default: {DEFAULT_BATCH_SIZE})')
    parser.add_argument('--port', type=int, default=8768,
                        help='Local port (default: 8768)')
    parser.add_argument('--height', type=int, default=600,
                        help='Image display height in pixels (default: 600)')
    parser.add_argument('--collection', type=str, default=None,
                        help="Filter by gpp_no prefix, e.g. 'met_' or 'bapd_'")
    parser.add_argument('--sample-file', type=str, default=None,
                        help="CSV with gpp_no and sample columns; only sample=1 pots shown")
    parser.add_argument('--no-sam', action='store_true',
                        help='Disable SAM editing (review-only mode)')
    parser.add_argument('--seed', type=int, default=None,
                        help='Seed for randomized review order (default: fresh random each run)')
    args = parser.parse_args()

    FOLDER = GDRIVE_SEG_OUTPUT
    BATCH_SIZE = args.batch_size

    if not FOLDER.is_dir():
        print(f"Error: Google Drive segmentation output not found at\n  {FOLDER}")
        return
    if not MANIFEST_PATH.is_file():
        print(f"Error: manifest not found at\n  {MANIFEST_PATH}")
        return
    if not ORIGINALS_DIR.is_dir():
        print(f"Error: OneDrive originals not found at\n  {ORIGINALS_DIR}")
        return

    IMG_HEIGHT = args.height
    DECISIONS_FILE = FOLDER / DECISIONS_FNAME
    EDIT_LOG_FILE = FOLDER / EDIT_LOG_FNAME

    print(f'Overlays:   {FOLDER / OVERLAYS_SUBDIR}')
    print(f'Masks:      {FOLDER / MASKS_SUBDIR}')
    print(f'Status CSV: {FOLDER / STATUS_CSV_NAME}')
    print(f'Decisions:  {DECISIONS_FILE}')
    print(f'Edit log:   {EDIT_LOG_FILE} (unified with prior passes)')
    print(f'Originals:  {ORIGINALS_DIR}')
    print(f'Manifest:   {MANIFEST_PATH}')
    print(f'Batch size: {BATCH_SIZE}')
    if args.collection:
        print(f'Collection: {args.collection}')
    if args.sample_file:
        print(f'Sample:     {args.sample_file}')

    if not args.no_sam:
        if not load_sam():
            print('\nSAM failed to load. Start with --no-sam to run in review-only mode.')
            return
    else:
        print('SAM editing disabled (--no-sam)')

    print('\nBuilding index...')
    ALL_POTS[:] = build_full_index(FOLDER, collection=args.collection,
                                   sample_file=args.sample_file,
                                   seed=args.seed)
    if not ALL_POTS:
        print('No new pots to review.')
        return

    DECISIONS.update(load_decisions())
    n_remaining = load_batch()
    if not POTS:
        print('No undecided pots in current session.')
        return

    n_decided = len(DECISIONS)
    print(f'{len(ALL_POTS)} total to review, {n_decided} already decided this session')
    print(f'Loaded batch of {len(POTS)} pots ({n_remaining} remaining)')

    url = f'http://localhost:{args.port}'
    print(f'\nOpening {url}  (Ctrl-C to quit)')
    threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    server = HTTPServer(('localhost', args.port), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print(f'\nStopped. Decisions saved to: {DECISIONS_FILE}')
        if EDIT_LOG_FILE.exists():
            print(f'Edits logged to:      {EDIT_LOG_FILE}')


if __name__ == '__main__':
    main()
