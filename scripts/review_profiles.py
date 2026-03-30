#!/usr/bin/env python3
"""
review_profiles.py — QC review of Phase 1 staging JPGs before sign-off.

Shows one pot at a time, ordered best-first (ascending contour_curvature).
Auto-failed pots (auto_status=fail) get a red border; passed get a green border.

Controls:
    →  or  Keep button   = keep (default, no action needed)
    R  or  Reject button = reject (marks for manual exclusion)
    ←                    = go back

Saves rejections to <folder>/manual_rejections.json after every action.
Resume safely across sessions — already-decided pots are skipped over on load.

Usage:
    python scripts/review_profiles.py /path/to/local/staging/batch_001 [--port PORT]
"""

import argparse
import csv
import json
import os
import threading
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

# ── Globals ───────────────────────────────────────────────────────────────────

FOLDER = None
POTS = []             # list of dicts: gpp_no, path, auto_status, contour_curvature
REJECTIONS = {}       # gpp_no -> 'kept' | 'rejected'
REJECTIONS_FILE = None
IMG_HEIGHT = 520

# ── Index ─────────────────────────────────────────────────────────────────────

def build_index(folder: Path) -> list:
    """
    Build ordered list of pots from pipeline_status_batch.csv.
    Order: auto-passed first (ascending curvature), then auto-failed (ascending curvature).
    Falls back to alphabetical scan of JPGs if no status CSV.
    """
    status_csv = folder / 'pipeline_status_batch.csv'
    pots = []

    if status_csv.exists():
        with open(status_csv, newline='') as f:
            reader = csv.DictReader(f)
            for row in reader:
                gpp_no = row['gpp_no']
                jpg = folder / f'{gpp_no}.jpg'
                if not jpg.exists():
                    continue
                try:
                    curv = float(row['contour_curvature']) if row['contour_curvature'] else float('inf')
                except (ValueError, KeyError):
                    curv = float('inf')
                pots.append({
                    'gpp_no': gpp_no,
                    'path': jpg,
                    'auto_status': row.get('auto_status', 'pass'),
                    'contour_curvature': curv,
                    'mask_coverage': row.get('mask_coverage', ''),
                    'mask_n_components': row.get('mask_n_components', ''),
                    'contour_failed': row.get('contour_failed', ''),
                })
        # Sort: passed first (ascending curvature), then failed (ascending curvature)
        passed = sorted([p for p in pots if p['auto_status'] == 'pass'],
                        key=lambda p: p['contour_curvature'])
        failed = sorted([p for p in pots if p['auto_status'] != 'pass'],
                        key=lambda p: p['contour_curvature'])
        pots = passed + failed
        print(f'  Status CSV found: {len(passed)} passed, {len(failed)} failed')
    else:
        print('  No pipeline_status_batch.csv — scanning JPGs alphabetically')
        for jpg in sorted(folder.glob('*.jpg')):
            if jpg.stem.endswith('_qc'):
                continue
            pots.append({
                'gpp_no': jpg.stem,
                'path': jpg,
                'auto_status': 'unknown',
                'contour_curvature': float('inf'),
                'mask_coverage': '',
                'mask_n_components': '',
                'contour_failed': '',
            })

    return pots


# ── Persistence ───────────────────────────────────────────────────────────────

def load_rejections():
    if REJECTIONS_FILE.exists():
        with open(REJECTIONS_FILE) as f:
            return json.load(f)
    return {}

def save_rejections():
    with open(REJECTIONS_FILE, 'w') as f:
        json.dump(REJECTIONS, f, indent=2)

# ── Renderer ──────────────────────────────────────────────────────────────────

BTN = "display:inline-block;padding:8px 20px;color:white;text-decoration:none;border-radius:4px;font-size:15px;cursor:pointer;border:none;"

def render_pot(idx: int) -> str:
    total     = len(POTS)
    n_rej     = sum(1 for v in REJECTIONS.values() if v == 'rejected')
    n_kept    = sum(1 for v in REJECTIONS.values() if v == 'kept')
    n_decided = n_rej + n_kept
    pct       = int(100 * idx / total) if total else 0

    if idx >= total:
        return f'''<!DOCTYPE html>
<html><body style="font-family:sans-serif;margin:40px">
  <h2>All done.</h2>
  <p>{total} pots reviewed. {n_rej} manually rejected, {n_kept} kept.</p>
  <p>Run <code>approve_profiles.py</code> locally to commit approved profiles.</p>
</body></html>'''

    pot = POTS[idx]
    gpp_no      = pot['gpp_no']
    img_path    = pot['path']
    auto_status = pot['auto_status']
    curv        = pot['contour_curvature']
    cov         = pot['mask_coverage']
    comp        = pot['mask_n_components']
    ctfail      = pot['contour_failed']

    decision = REJECTIONS.get(gpp_no)  # 'kept', 'rejected', or None
    is_rejected = decision == 'rejected'

    # Border colour: green = auto-passed & not rejected, red = auto-failed or rejected
    if is_rejected:
        border_color = '#dc3545'
        border_px = 5
    elif auto_status == 'pass':
        border_color = '#28a745'
        border_px = 4
    else:
        border_color = '#dc3545'
        border_px = 4

    prev_url = f'/?idx={idx-1}' if idx > 0 else ''
    next_url = f'/?idx={idx+1}'

    status_badge = (
        '<span style="background:#dc3545;color:white;padding:3px 10px;border-radius:4px;font-size:13px">rejected</span>'
        if is_rejected else
        f'<span style="background:{"#28a745" if auto_status=="pass" else "#dc3545"};color:white;padding:3px 10px;border-radius:4px;font-size:13px">'
        f'{"auto-pass" if auto_status=="pass" else "auto-fail"}'
        '</span>'
    )

    manual_badge = ''
    if decision == 'kept':
        manual_badge = ' <span style="background:#0066cc;color:white;padding:3px 8px;border-radius:4px;font-size:12px">kept</span>'
    elif decision == 'rejected':
        manual_badge = ' <span style="background:#6c757d;color:white;padding:3px 8px;border-radius:4px;font-size:12px">rejected</span>'

    undo_btn = (
        '<button onclick="undo()" style="padding:3px 10px;background:#888;color:white;'
        'border:none;border-radius:4px;cursor:pointer;font-size:12px;margin-left:8px">Undo</button>'
        if decision else ''
    )

    # Metric summary
    curv_str = f'{curv:.0f}' if curv != float('inf') else 'n/a'
    metrics = f'cov={cov} | comp={comp} | curv={curv_str} | ctfail={ctfail}'

    prev_btn = (
        f'<a href="{prev_url}" style="{BTN}background:#888;">&#8592; Prev</a>'
        if prev_url else
        f'<span style="{BTN}background:#ccc;color:#aaa;">&#8592; Prev</span>'
    )

    return f'''<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>GPP Profiles — {gpp_no}</title>
  <style>body{{font-family:sans-serif;margin:20px;background:#f8f8f8}}</style>
</head>
<body>
  <!-- Progress bar -->
  <div style="margin-bottom:10px;display:flex;align-items:center;gap:12px">
    <span style="font-size:13px;color:#555">
      pot <strong>{idx+1}/{total}</strong> &nbsp;|&nbsp;
      <strong style="color:#dc3545">{n_rej}</strong> rejected &nbsp;|&nbsp;
      <strong style="color:#0066cc">{n_kept}</strong> explicitly kept
    </span>
    <div style="flex:1;max-width:300px;background:#ddd;border-radius:4px;height:10px">
      <div style="width:{pct}%;background:#0066cc;border-radius:4px;height:10px"></div>
    </div>
    <span style="font-size:12px;color:#999">{pct}%</span>
  </div>

  <!-- Header -->
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:10px;flex-wrap:wrap">
    <span style="font-size:18px;font-weight:bold;font-family:monospace">{gpp_no}</span>
    {status_badge}{manual_badge}{undo_btn}
  </div>

  <!-- Metrics -->
  <div style="font-size:12px;color:#666;margin-bottom:10px;font-family:monospace">{metrics}</div>

  <!-- Image -->
  <div style="margin-bottom:16px">
    <img src="/img?path={img_path}"
         height="{IMG_HEIGHT}"
         style="border:{border_px}px solid {border_color};border-radius:6px;display:block"
         alt="{gpp_no}">
  </div>

  <!-- Navigation -->
  <div style="display:flex;gap:10px;align-items:center">
    {prev_btn}
    <button onclick="keepAndNext()" style="{BTN}background:#0066cc;">Keep &#8594;</button>
    <button onclick="rejectAndNext()" style="{BTN}background:#dc3545;">Reject &#8594;</button>
    <span style="font-size:12px;color:#999;margin-left:8px">
      ← → arrow keys &nbsp;|&nbsp; R = reject
    </span>
  </div>

  <script>
    const nextUrl  = "{next_url}";
    const prevUrl  = "{prev_url}";
    const gppNo    = "{gpp_no}";

    function keepAndNext() {{
      fetch('/keep', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{gpp_no: gppNo}})
      }}).then(() => window.location = nextUrl);
    }}

    function rejectAndNext() {{
      fetch('/reject', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{gpp_no: gppNo}})
      }}).then(() => window.location = nextUrl);
    }}

    function undo() {{
      fetch('/undo', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{gpp_no: gppNo}})
      }}).then(() => location.reload());
    }}

    document.addEventListener('keydown', e => {{
      if      (e.key === 'ArrowRight') keepAndNext();
      else if (e.key === 'ArrowLeft' && prevUrl) window.location = prevUrl;
      else if (e.key === 'r' || e.key === 'R') rejectAndNext();
    }});
  </script>
</body>
</html>'''

# ── Handler ───────────────────────────────────────────────────────────────────

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args): pass

    def do_GET(self):
        parsed = urlparse(self.path)

        if parsed.path == '/img':
            params = parse_qs(parsed.query)
            path = Path(params.get('path', [''])[0])
            if path.is_file() and path.suffix.lower() in ('.jpg', '.jpeg', '.png'):
                data = path.read_bytes()
                self.send_response(200)
                self.send_header('Content-Type', 'image/jpeg')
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
                # Resume: start from first undecided pot
                decided = set(REJECTIONS.keys())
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

        if self.path == '/keep':
            gpp_no = body.get('gpp_no', '')
            if gpp_no:
                REJECTIONS[gpp_no] = 'kept'
                save_rejections()
            self._ok()

        elif self.path == '/reject':
            gpp_no = body.get('gpp_no', '')
            if gpp_no:
                REJECTIONS[gpp_no] = 'rejected'
                save_rejections()
            self._ok()

        elif self.path == '/undo':
            gpp_no = body.get('gpp_no', '')
            REJECTIONS.pop(gpp_no, None)
            save_rejections()
            self._ok()

        else:
            self.send_response(404); self.end_headers()

    def _ok(self):
        resp = json.dumps({'ok': True}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(resp)))
        self.end_headers()
        self.wfile.write(resp)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    global FOLDER, POTS, IMG_HEIGHT, REJECTIONS, REJECTIONS_FILE

    parser = argparse.ArgumentParser(
        description='Review Phase 1 staging JPGs for the GPP profiling pipeline.'
    )
    parser.add_argument('folder', type=Path,
                        help='Path to local staging folder (e.g. batch_001/)')
    parser.add_argument('--port', type=int, default=8767,
                        help='Local port for the review server (default: 8767)')
    parser.add_argument('--height', type=int, default=520,
                        help='Image display height in pixels (default: 520)')
    args = parser.parse_args()

    FOLDER = args.folder.resolve()
    if not FOLDER.is_dir():
        print(f"Error: '{FOLDER}' is not a directory")
        return

    IMG_HEIGHT = args.height
    REJECTIONS_FILE = FOLDER / 'manual_rejections.json'

    print('Building index...')
    POTS[:] = build_index(FOLDER)
    if not POTS:
        print('No pots found. Check the folder contains JPGs.')
        return
    print(f'Found {len(POTS)} pots')

    REJECTIONS.update(load_rejections())
    n_decided = sum(1 for v in REJECTIONS.values() if v in ('kept', 'rejected'))
    n_rej = sum(1 for v in REJECTIONS.values() if v == 'rejected')
    print(f'{n_decided} already decided ({n_rej} rejected), resuming from first undecided')

    url = f'http://localhost:{args.port}'
    print(f'Opening {url}  (Ctrl-C to quit)')
    print('Controls: → keep  |  R = reject  |  ← back\n')
    threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    server = HTTPServer(('localhost', args.port), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        n_rej_final = sum(1 for v in REJECTIONS.values() if v == 'rejected')
        print(f'\nStopped. {n_rej_final}/{len(POTS)} rejected.')
        print(f'Rejections saved to: {REJECTIONS_FILE}')

if __name__ == '__main__':
    main()
