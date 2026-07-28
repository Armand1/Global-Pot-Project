#!/usr/bin/env python3
"""
review_masks.py — Visual QC review of segmentation mask overlays.

Reads overlays directly from the Google Drive sync folder on this Mac.
On approve: updates the local manifest, pushes it to Google Drive (for Colab),
and pushes kept masks to OneDrive (for profiling).

Reviews in batches (default 1000) for responsiveness with large runs.
After each batch: approve or continue to the next batch.

Controls:
    →  or  Keep button   = keep mask (default for auto-pass)
    R  or  Reject button = reject mask
    F                    = flag pot for manual fix (e.g. upside-down, two pots)
    B                    = bad pot (should never have entered dataset)
    ←                    = go back

Saves decisions to mask_review.json after every action.
Resume safely across sessions — opens at first undecided pot.

Usage:
    python3 scripts/review_masks.py [--batch-size 1000] [--port PORT] [--height HEIGHT]
"""

import argparse
import csv
import datetime
import json
import os
import subprocess
import threading
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from PIL import Image

# ── Configured paths ─────────────────────────────────────────────────────────

HOME = Path.home()

# Google Drive sync folder (read overlays + status CSV from here)
GDRIVE_SEG_OUTPUT = (HOME / 'Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com'
                     / 'My Drive/GPP profiling staging/segmentation_output')

# Local repo paths
REPO_ROOT = HOME / 'Documents/Global-Pot-Project'
MANIFEST_PATH = REPO_ROOT / 'main_data/originals_manifest.csv'

# rclone remotes (for pushing after approve)
RCLONE_GDRIVE_MANIFEST = 'gdrive:GPP segmentation/originals_manifest.csv'
RCLONE_ONEDRIVE_MASKS = 'onedrive:Global Pot Project  Master/images/derived/segmented'

# ── Globals ──────────────────────────────────────────────────────────────────

# ── Default batch size — edit this to change the default ────────────────────
DEFAULT_BATCH_SIZE = 1000

FOLDER = None
ALL_POTS = []      # full sorted list of unreviewd pots
POTS = []          # current batch slice
BATCH_SIZE = DEFAULT_BATCH_SIZE
BATCH_OFFSET = 0   # which batch we're on
DECISIONS = {}     # gpp_no -> 'keep' | 'reject_mask' | 'fix_pot' | 'bad_pot'
DECISIONS_FILE = None
IMG_HEIGHT = 300

# ── Index ────────────────────────────────────────────────────────────────────

def build_full_index(folder: Path, collection: str = None,
                     sample_file: str = None) -> list:
    """Build ordered list of pots to review.

    Scans the overlay directory for images, enriches with status CSV data
    when available. Sorted by file modification time (newest first) so the
    most recent segmentation run appears at the top.

    Only includes pots that don't already have a mask_status in the manifest,
    so previously reviewed pots are skipped automatically.

    Args:
        folder: segmentation output folder
        collection: optional prefix filter, e.g. 'met_' or 'bapd_'
        sample_file: optional CSV with gpp_no + sample columns; only
                     gpp_nos with sample==1 are shown
    """
    # Load sample filter if provided
    sample_set = None
    if sample_file:
        sample_set = set()
        with open(sample_file, newline='') as f:
            for row in csv.DictReader(f):
                if row.get('sample', '0') == '1':
                    sample_set.add(row['gpp_no'])
        print(f'  Sample filter: {len(sample_set)} gpp_nos from {sample_file}')
    status_csv = folder / 'segmentation_status.csv'
    overlays_dir = folder / 'mask_overlays'
    pots = []

    # Load manifest to find already-reviewed pots
    already_reviewed = set()
    if MANIFEST_PATH.exists():
        with open(MANIFEST_PATH, newline='') as f:
            for row in csv.DictReader(f):
                status = row.get('mask_status', '')
                if status:
                    already_reviewed.add(row.get('gpp_no', ''))

    # Build a lookup from the status CSV (if it exists)
    status_lookup = {}
    if status_csv.exists():
        with open(status_csv, newline='') as f:
            for row in csv.DictReader(f):
                status_lookup[row['gpp_no']] = row

    # Scan the overlay directory for all images
    if overlays_dir.is_dir():
        for jpg in overlays_dir.glob('*.jpg'):
            gpp_no = jpg.stem
            if gpp_no in already_reviewed:
                continue
            if collection and not gpp_no.startswith(collection):
                continue
            if sample_set is not None and gpp_no not in sample_set:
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

    # Sort by file modification time, newest first
    pots.sort(key=lambda p: -p['_mtime'])

    n_skipped = len(already_reviewed)
    n_with_status = sum(1 for p in pots if p['seg_method'] != '?')
    coll_msg = f' (collection: {collection})' if collection else ''
    print(f'  {len(pots)} overlays to review{coll_msg}'
          f' ({n_with_status} with status CSV data,'
          f' {n_skipped} already reviewed — skipped)')

    return pots


def load_batch():
    """Load the next batch from ALL_POTS into POTS, skipping already-decided."""
    global POTS, BATCH_OFFSET
    # Filter out pots already decided in this session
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
    """Write decisions to manifest, push manifest to Google Drive,
    push kept masks to OneDrive."""
    if not MANIFEST_PATH.exists():
        return False, 'Manifest not found'

    today = datetime.date.today().isoformat()
    steps = []

    # ── Step 1: Update local manifest ─────────────────────────────────────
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

    # ── Step 2: Push manifest to Google Drive (for Colab) ─────────────────
    r = subprocess.run(
        ['rclone', 'copyto', str(MANIFEST_PATH), RCLONE_GDRIVE_MANIFEST],
        capture_output=True, text=True, timeout=120)
    if r.returncode == 0:
        steps.append('manifest pushed to Google Drive')
    else:
        steps.append(f'Google Drive push FAILED: {r.stderr.strip()[:80]}')

    # ── Step 3: Push kept masks to OneDrive ───────────────────────────────
    masks_dir = FOLDER / 'masks'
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

    # Remove approved pots from ALL_POTS so next batch advances
    approved_set = set(DECISIONS.keys())
    ALL_POTS[:] = [p for p in ALL_POTS if p['gpp_no'] not in approved_set]
    DECISIONS.clear()
    save_decisions()

    return True, ' | '.join(steps)


# ── Rotation ─────────────────────────────────────────────────────────────────

def rotate_pot_images(gpp_no: str, angle: float) -> tuple:
    """Rotate the mask and overlay for a pot by the given angle (degrees).

    Positive angle = counter-clockwise. Mask background filled with white (255).
    Overlay background filled with black (0).

    Returns (ok: bool, message: str).
    """
    masks_dir = FOLDER / 'masks'
    overlays_dir = FOLDER / 'mask_overlays'

    mask_path = masks_dir / f'{gpp_no}.png'
    overlay_path = overlays_dir / f'{gpp_no}.jpg'

    rotated = []

    if mask_path.is_file():
        img = Image.open(mask_path)
        img = img.rotate(angle, resample=Image.BICUBIC, expand=True,
                         fillcolor=255)
        img.save(mask_path)
        rotated.append('mask')

    if overlay_path.is_file():
        img = Image.open(overlay_path)
        img = img.rotate(angle, resample=Image.BICUBIC, expand=True,
                         fillcolor=(0, 0, 0))
        img.save(overlay_path, quality=95)
        rotated.append('overlay')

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
        # Batch done — show approve / next batch page
        more_remaining = total_remaining - 0  # POTS already excluded decided
        # Actually recalc: after this batch, how many are left?
        remaining_after = len([p for p in ALL_POTS if p['gpp_no'] not in DECISIONS]) - 0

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
      fetch('/approve', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{}})
      }}).then(r => r.json()).then(data => {{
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
      fetch('/next-batch', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{}})
      }}).then(() => window.location = '/?idx=0');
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

    # Border colour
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

    # Status badge
    if decision:
        label, color = DECISION_LABELS.get(decision, (decision, '#888'))
        status_badge = f'<span style="background:{color};color:white;padding:3px 10px;border-radius:4px;font-size:13px">{label}</span>'
    else:
        bg = '#28a745' if auto_pass else '#dc3545'
        txt = 'auto-pass' if auto_pass else 'auto-fail'
        status_badge = f'<span style="background:{bg};color:white;padding:3px 10px;border-radius:4px;font-size:13px">{txt}</span>'

    undo_btn = (
        '<button onclick="undo()" style="padding:3px 10px;background:#888;color:white;'
        'border:none;border-radius:4px;cursor:pointer;font-size:12px;margin-left:8px">Undo</button>'
        if decision else ''
    )

    # Stats line — plain text, no black bar
    stats = f'{method} &nbsp;|&nbsp; cov={cov:.3f} &nbsp;|&nbsp; comp={comp}'

    # Progress: show batch position and overall
    batch_pct = int(100 * (idx + 1) / total) if total else 0
    overall_pct = int(100 * n_decided / len(ALL_POTS)) if ALL_POTS else 0

    prev_btn = (
        f'<a href="{prev_url}" style="{BTN}background:#888;">&#8592; Prev</a>'
        if prev_url else
        f'<span style="{BTN}background:#ccc;color:#aaa;">&#8592; Prev</span>'
    )

    # Preload the next few overlays so they're in the browser cache by the
    # time the user advances. Covers typical Google Drive fetch latency.
    PRELOAD_AHEAD = 3
    preload_tags = ''.join(
        f'<link rel="preload" as="image" href="/img?path={POTS[j]["overlay"]}">'
        for j in range(idx + 1, min(idx + 1 + PRELOAD_AHEAD, total))
    )

    return f'''<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Mask Review — {gpp_no}</title>
  <style>body{{font-family:sans-serif;margin:20px;background:#f8f8f8}}</style>
  {preload_tags}
</head>
<body>
  <!-- Progress -->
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

  <!-- Header -->
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:6px;flex-wrap:wrap">
    <span style="font-size:18px;font-weight:bold;font-family:monospace">{gpp_no}</span>
    {status_badge}{undo_btn}
  </div>

  <!-- Stats — plain text, no black bar -->
  <div style="font-size:13px;color:#555;margin-bottom:10px;font-family:monospace">{stats}</div>

  <!-- Overlay image -->
  <div style="margin-bottom:16px">
    <img src="/img?path={pot['overlay']}"
         height="{IMG_HEIGHT}"
         style="border:{border_px}px solid {border_color};border-radius:6px;display:block"
         alt="{gpp_no}">
  </div>

  <!-- Actions -->
  <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
    {prev_btn}
    <button onclick="act('keep')"    style="{BTN}background:#28a745;">Keep &#8594;</button>
    <button onclick="act('reject_mask')" style="{BTN}background:#dc3545;">Reject mask (R)</button>
    <button onclick="act('fix_pot')"  style="{BTN}background:#e68a00;">Fix pot (F)</button>
    <button onclick="act('bad_pot')"  style="{BTN}background:#6c757d;">Bad pot (B)</button>
    <span style="font-size:12px;color:#999;margin-left:8px">
      &#8594; keep &nbsp;|&nbsp; R reject &nbsp;|&nbsp; F fix &nbsp;|&nbsp; B bad &nbsp;|&nbsp; &#8592; back
    </span>
  </div>

  <!-- Rotation controls -->
  <div style="margin-top:12px;display:flex;gap:6px;align-items:center;flex-wrap:wrap">
    <span style="font-size:13px;color:#555;margin-right:4px">Rotate:</span>
    <button onclick="rot(-90)"  style="{BTN}background:#5b6abf;font-size:12px;padding:5px 10px">-90&deg;</button>
    <button onclick="rot(-5)"   style="{BTN}background:#5b6abf;font-size:12px;padding:5px 10px">-5&deg;</button>
    <button onclick="rot(-1)"   style="{BTN}background:#5b6abf;font-size:12px;padding:5px 10px">-1&deg;</button>
    <button onclick="rot(1)"    style="{BTN}background:#5b6abf;font-size:12px;padding:5px 10px">+1&deg;</button>
    <button onclick="rot(5)"    style="{BTN}background:#5b6abf;font-size:12px;padding:5px 10px">+5&deg;</button>
    <button onclick="rot(90)"   style="{BTN}background:#5b6abf;font-size:12px;padding:5px 10px">+90&deg;</button>
    <span id="rot-status" style="font-size:12px;color:#555;margin-left:8px"></span>
  </div>

  <script>
    const nextUrl = "{next_url}";
    const prevUrl = "{prev_url}";
    const gppNo   = "{gpp_no}";

    function act(action) {{
      fetch('/decide', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{gpp_no: gppNo, decision: action}})
      }}).then(() => window.location = nextUrl);
    }}

    function undo() {{
      fetch('/undo', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{gpp_no: gppNo}})
      }}).then(() => location.reload());
    }}

    function rot(angle) {{
      document.getElementById('rot-status').innerText = 'Rotating...';
      fetch('/rotate', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{gpp_no: gppNo, angle: angle}})
      }}).then(r => r.json()).then(data => {{
        if (data.ok) {{
          document.getElementById('rot-status').innerText = data.message;
          // Refresh the image by cache-busting
          const img = document.querySelector('img');
          img.src = img.src.split('&_t=')[0] + '&_t=' + Date.now();
        }} else {{
          document.getElementById('rot-status').innerText = 'Error: ' + data.message;
        }}
      }});
    }}

    document.addEventListener('keydown', e => {{
      if      (e.key === 'ArrowRight')             act('keep');
      else if (e.key === 'ArrowLeft' && prevUrl)   window.location = prevUrl;
      else if (e.key === 'r' || e.key === 'R')     act('reject_mask');
      else if (e.key === 'f' || e.key === 'F')     act('fix_pot');
      else if (e.key === 'b' || e.key === 'B')     act('bad_pot');
    }});
  </script>
</body>
</html>'''


# ── Handler ──────────────────────────────────────────────────────────────────

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args): pass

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
                # Resume: first undecided in current batch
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
        body = json.loads(self.rfile.read(length))

        if self.path == '/decide':
            gpp_no = body.get('gpp_no', '')
            decision = body.get('decision', '')
            if gpp_no and decision in ('keep', 'reject_mask', 'fix_pot', 'bad_pot'):
                DECISIONS[gpp_no] = decision
                save_decisions()
            self._ok()

        elif self.path == '/undo':
            gpp_no = body.get('gpp_no', '')
            DECISIONS.pop(gpp_no, None)
            save_decisions()
            self._ok()

        elif self.path == '/approve':
            ok, message = approve_to_manifest()
            resp = json.dumps({'ok': ok, 'message': message}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        elif self.path == '/rotate':
            gpp_no = body.get('gpp_no', '')
            angle = body.get('angle', 0)
            ok, message = rotate_pot_images(gpp_no, angle)
            resp = json.dumps({'ok': ok, 'message': message}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        elif self.path == '/next-batch':
            n_remaining = load_batch()
            resp = json.dumps({'ok': True, 'remaining': n_remaining}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        else:
            self.send_response(404); self.end_headers()

    def _ok(self):
        resp = json.dumps({'ok': True}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(resp)))
        self.end_headers()
        self.wfile.write(resp)


# ── Main ─────────────────────────────────────────────────────────────────────

def main():
    global FOLDER, ALL_POTS, POTS, BATCH_SIZE, IMG_HEIGHT, DECISIONS, DECISIONS_FILE

    parser = argparse.ArgumentParser(
        description='Visual QC review of segmentation mask overlays.')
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
    args = parser.parse_args()

    FOLDER = GDRIVE_SEG_OUTPUT
    BATCH_SIZE = args.batch_size

    if not FOLDER.is_dir():
        print(f"Error: Google Drive segmentation output not found at\n  {FOLDER}")
        print('Is Google Drive for Desktop running and synced?')
        return

    if not MANIFEST_PATH.is_file():
        print(f"Error: manifest not found at\n  {MANIFEST_PATH}")
        return

    IMG_HEIGHT = args.height
    DECISIONS_FILE = FOLDER / 'mask_review.json'

    print(f'Overlays:   {FOLDER / "mask_overlays"}')
    print(f'Masks:      {FOLDER / "masks"}')
    print(f'Manifest:   {MANIFEST_PATH}')
    print(f'Batch size: {BATCH_SIZE}')
    if args.collection:
        print(f'Collection: {args.collection}')
    if args.sample_file:
        print(f'Sample:     {args.sample_file}')

    print('\nBuilding index...')
    ALL_POTS[:] = build_full_index(FOLDER, collection=args.collection,
                                   sample_file=args.sample_file)
    if not ALL_POTS:
        print('No new pots to review. All overlays already have a mask_status in the manifest.')
        return

    DECISIONS.update(load_decisions())
    n_remaining = load_batch()

    if not POTS:
        print('No undecided pots in current session. Clear mask_review.json to start fresh.')
        return

    n_decided = len(DECISIONS)
    counts = {}
    for v in DECISIONS.values():
        counts[v] = counts.get(v, 0) + 1
    print(f'{len(ALL_POTS)} total to review, {n_decided} already decided this session')
    print(f'Loaded batch of {len(POTS)} pots ({n_remaining} remaining)')

    url = f'http://localhost:{args.port}'
    print(f'\nOpening {url}  (Ctrl-C to quit)')
    print('Controls: -> keep  |  R reject mask  |  F fix pot  |  B bad pot  |  <- back')
    print('End of batch: Approve (sync) or Next batch\n')
    threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    server = HTTPServer(('localhost', args.port), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print(f'\nStopped. Decisions saved to: {DECISIONS_FILE}')
        counts = {}
        for v in DECISIONS.values():
            counts[v] = counts.get(v, 0) + 1
        for k, n in sorted(counts.items()):
            print(f'  {k}: {n}')


if __name__ == '__main__':
    main()
