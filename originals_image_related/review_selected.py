#!/usr/bin/env python3
"""
review_selected.py — QC review of images selected for intake.

Arrow right (or click Next) = keep and advance.
Click image (or Reject button) = reject and advance.
Arrow left = go back.

Saves rejections to <folder>/rejections.json after every action.
Resume safely across sessions.

Usage:
    python scripts/review_selected.py <folder> [--port PORT] [--height PX]

    python scripts/review_selected.py <folder> --export
      Moves rejected files to <folder>/../rejected_qc/
      Leaves kept files in place for intake.

Works on both singletons (for_intake/) and pre-selected multiples.
Expects pot_number####.0_url.img_N.jpg filenames OR bapd_####.jpg.
"""

import argparse
import json
import re
import shutil
import threading
import webbrowser
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

# ── Globals ───────────────────────────────────────────────────────────────────

FOLDER = None
POTS = []           # list of (pot_num_str, Path)  — one image per pot
ALL_POT_FILES = {}  # pot_num_str -> [all Path images for that pot]
IMG_HEIGHT = 480
REJECTIONS = {}     # pot_num_str -> chosen filename or 'rejected'
REJECTIONS_FILE = None
ONLY_MODE = False   # True when --only is active

# ── Index ─────────────────────────────────────────────────────────────────────

def build_index(folder: Path) -> list:
    """One entry per pot, ordered by ranked_candidates.csv if present, else alphabetically."""
    pat_multi  = re.compile(r'pot_number(\d+)\.0_', re.IGNORECASE)
    pat_bapd   = re.compile(r'bapd_(\d+)', re.IGNORECASE)

    pots = {}
    for f in sorted(folder.iterdir()):
        if not f.is_file(): continue
        if f.suffix.lower() not in ('.jpg','.jpeg','.png','.tif','.tiff'): continue
        m = pat_multi.search(f.name) or pat_bapd.search(f.name)
        if m:
            pot_num = m.group(1)
            if pot_num not in pots:
                pots[pot_num] = f

    # If there's a selections.json (multiples workflow), use the chosen file
    sel_file = folder / 'selections.json'
    if sel_file.exists():
        with open(sel_file) as f:
            selections = json.load(f)
        for pot_num, chosen in selections.items():
            if chosen and chosen != 'none':
                candidate = folder / chosen
                if candidate.exists():
                    pots[pot_num] = candidate

    # If ranked_candidates.csv exists in folder or parent, use that order (best-first)
    for ranked_csv in [folder / 'ranked_candidates.csv',
                       folder.parent / 'ranked_candidates.csv']:
        if ranked_csv.exists():
            import csv
            ranked = []
            with open(ranked_csv) as f:
                for row in csv.DictReader(f):
                    pot_num = row['pot_num']
                    best_file = folder / row['best_file']
                    if best_file.exists() and pot_num in pots:
                        ranked.append((pot_num, best_file))
            # Append any pots not in ranked CSV at the end
            ranked_pots = {p for p, _ in ranked}
            extras = [(p, f) for p, f in sorted(pots.items(), key=lambda x: int(x[0]))
                      if p not in ranked_pots]
            print(f'  Using ranked order: {len(ranked)} ranked + {len(extras)} unranked')
            return ranked + extras

    return sorted(pots.items(), key=lambda x: int(x[0]))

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
    total    = len(POTS)
    rejected = sum(1 for k, v in REJECTIONS.items() if k != '__progress__' and v == 'rejected')
    pct      = int(100 * idx / total) if total else 0

    if idx >= total:
        return f'''<html><body style="font-family:sans-serif;margin:40px">
        <h2>All done.</h2>
        <p>{total} pots reviewed. {rejected} rejected.</p>
        </body></html>'''

    pot_num, best_path = POTS[idx]
    current = REJECTIONS.get(pot_num)  # filename chosen, 'rejected', or None
    is_rejected = current == 'rejected'

    # All images for this pot (sorted by img_N)
    all_imgs = ALL_POT_FILES.get(pot_num, [best_path])
    selected_file = current if (current and current != 'rejected') else best_path.name

    prev_url    = f'/?idx={idx-1}' if idx > 0 else ''
    next_url    = f'/?idx={idx+1}'
    prev_url_js = prev_url

    # Image cards
    cards = ''
    for f in all_imgs:
        m = re.search(r'img_(\d+)', f.name, re.IGNORECASE)
        label = f'img_{m.group(1)}' if m else f.name
        is_sel = (not is_rejected) and f.name == selected_file
        is_best = (not is_rejected) and f.name == best_path.name and not is_sel
        border = '4px solid #28a745' if is_sel else ('4px solid #dc3545' if is_rejected else '3px solid #e0e0e0')
        badge = ''
        if is_sel:
            badge = '<div style="position:absolute;top:4px;right:4px;background:#28a745;color:white;padding:1px 6px;border-radius:3px;font-size:11px">✓</div>'
        elif is_best:
            badge = '<div style="position:absolute;top:4px;right:4px;background:#0066cc;color:white;padding:1px 6px;border-radius:3px;font-size:11px">AI</div>'
        cards += f'''
        <div style="text-align:center;margin:4px">
          <div style="position:relative;display:inline-block">
            <img src="/img?path={f}" height="{IMG_HEIGHT}"
                 style="border:{border};border-radius:6px;cursor:pointer;display:block"
                 onclick="selectImg('{f.name}')" title="{f.name}">
            {badge}
          </div>
          <div style="font-size:11px;color:#666;margin-top:3px">{label}</div>
        </div>'''

    n_imgs = len(all_imgs)
    status = '<span style="background:#dc3545;color:white;padding:3px 10px;border-radius:4px;font-size:13px">✗ rejected</span>' if is_rejected else f'<span style="background:#28a745;color:white;padding:3px 10px;border-radius:4px;font-size:13px">✓ keep: {selected_file}</span>'
    undo_btn = '<button onclick="undo()" style="padding:3px 10px;background:#888;color:white;border:none;border-radius:4px;cursor:pointer;font-size:12px;margin-left:8px">Undo</button>' if current else ''

    prev_btn   = f'<a href="{prev_url}" style="{BTN}background:#888;">&#8592; Prev</a>' if prev_url else f'<span style="{BTN}background:#ccc;color:#aaa;">&#8592; Prev</span>'
    keep_style = BTN + "background:#0066cc;"
    rej_style  = BTN + "background:#dc3545;"

    return f'''<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>GPP Review — {pot_num}</title>
  <style>body{{font-family:sans-serif;margin:20px;background:#fff}}</style>
</head>
<body>
  <!-- Progress -->
  <div style="margin-bottom:10px;display:flex;align-items:center;gap:12px">
    <span style="font-size:13px;color:#555">
      pot <strong>{idx+1}/{total}</strong> &nbsp;|&nbsp;
      <strong style="color:#dc3545">{rejected}</strong> rejected
    </span>
    <div style="flex:1;max-width:300px;background:#ddd;border-radius:4px;height:10px">
      <div style="width:{pct}%;background:#0066cc;border-radius:4px;height:10px"></div>
    </div>
    <span style="font-size:12px;color:#999">{pct}%</span>
  </div>

  <!-- Header -->
  <div style="display:flex;align-items:center;gap:12px;margin-bottom:14px;flex-wrap:wrap">
    <span style="font-size:18px;font-weight:bold;font-family:monospace">bapd_{pot_num}</span>
    <span style="color:#888;font-size:13px">({n_imgs} image{"s" if n_imgs>1 else ""}) — click to select best, → to keep, R to reject</span>
    {status}{undo_btn}
  </div>

  <!-- Images -->
  <div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:20px">
    {cards}
  </div>

  <!-- Nav -->
  <div style="display:flex;gap:10px;align-items:center">
    {prev_btn}
    <button onclick="keepAndNext()" style="{keep_style}">Keep &#8594;</button>
    <button onclick="rejectAndNext()" style="{rej_style}">Reject &#8594;</button>
    <span style="font-size:12px;color:#999;margin-left:8px">← → arrow keys &nbsp;|&nbsp; R = reject</span>
  </div>

  <script>
    const nextUrl = "{next_url}";
    const potNum  = "{pot_num}";
    const prevUrl = "{prev_url_js}";
    const selectedFile = "{selected_file}";

    function keepAndNext() {{
      fetch('/select_img', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{pot: potNum, file: selectedFile}})
      }}).then(() => window.location = nextUrl);
    }}

    function selectImg(filename) {{
      fetch('/select_img', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{pot: potNum, file: filename}})
      }}).then(() => location.reload());
    }}

    function rejectAndNext() {{
      fetch('/reject', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{pot: potNum}})
      }}).then(() => window.location = nextUrl);
    }}

    function undo() {{
      fetch('/undo', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{pot: potNum}})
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
            if path.is_file() and path.suffix.lower() in ('.jpg','.jpeg','.png','.tif','.tiff'):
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
                # For --only mode always start from 0; otherwise resume from last decided
                if ONLY_MODE:
                    idx = 0
                else:
                    decided = {p for p, _ in POTS if REJECTIONS.get(p)}
                    if decided:
                        last = max(i for i, (p, _) in enumerate(POTS) if p in decided)
                        idx = min(last + 1, len(POTS) - 1)
                    else:
                        idx = 0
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

        if self.path == '/reject':
            pot = body.get('pot', '')
            if pot:
                REJECTIONS[pot] = 'rejected'
                save_rejections()
            self._ok()

        elif self.path == '/select_img':
            pot  = body.get('pot', '')
            fname = body.get('file', '')
            if pot and fname:
                REJECTIONS[pot] = fname  # store chosen filename as the selection
                save_rejections()
            self._ok()

        elif self.path == '/undo':
            pot = body.get('pot', '')
            REJECTIONS.pop(pot, None)
            save_rejections()
            self._ok()

        elif self.path == '/progress':
            idx = body.get('idx', 0)
            REJECTIONS['__progress__'] = idx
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

# ── Export ────────────────────────────────────────────────────────────────────

def export(folder: Path):
    rej_file = folder / 'rejections.json'
    if not rej_file.exists():
        print('No rejections.json found.'); return
    with open(rej_file) as f:
        rejections = {k: v for k, v in json.load(f).items() if k != '__progress__'}

    rejected_dir = folder.parent / 'rejected_qc'
    rejected_dir.mkdir(exist_ok=True)

    pat_multi = re.compile(r'pot_number(\d+)\.0_', re.IGNORECASE)
    pat_bapd  = re.compile(r'bapd_(\d+)', re.IGNORECASE)
    intake_dir = folder.parent / 'for_intake'
    intake_dir.mkdir(exist_ok=True)
    moved = copied = undecided = 0

    for pot_num, decision in rejections.items():
        if decision == 'rejected':
            for f in folder.iterdir():
                m = pat_multi.search(f.name) or pat_bapd.search(f.name)
                if m and m.group(1) == pot_num:
                    shutil.move(str(f), rejected_dir / f.name)
                    moved += 1
        else:
            # decision is the chosen filename
            src = folder / decision
            if src.exists():
                shutil.copy2(src, intake_dir / f'bapd_{pot_num}.jpg')
                copied += 1

    # Pots with no decision: use ranked best
    pots_decided = set(rejections.keys())
    for pot_num, best_path in build_index(folder):
        if pot_num not in pots_decided:
            shutil.copy2(best_path, intake_dir / f'bapd_{pot_num}.jpg')
            undecided += 1

    print(f'Moved to rejected_qc/:         {moved} files ({len([v for v in rejections.values() if v=="rejected"])} pots)')
    print(f'Copied to for_intake/ (bapd_): {copied} explicitly selected')
    print(f'Copied to for_intake/ (bapd_): {undecided} undecided (used AI best pick)')
    print(f'Total for_intake/:             {copied + undecided}')

# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    global FOLDER, POTS, ALL_POT_FILES, IMG_HEIGHT, REJECTIONS, REJECTIONS_FILE, ONLY_MODE

    parser = argparse.ArgumentParser()
    parser.add_argument('folder', type=Path)
    parser.add_argument('--port', type=int, default=8766)
    parser.add_argument('--height', type=int, default=480)
    parser.add_argument('--export', action='store_true')
    parser.add_argument('--only', nargs='+', metavar='POT_NUM',
                        help='Review only these pot numbers')
    args = parser.parse_args()

    FOLDER = args.folder.resolve()
    if not FOLDER.is_dir():
        print(f"Error: '{FOLDER}' is not a directory"); return

    REJECTIONS_FILE = FOLDER / 'rejections.json'

    if args.export:
        export(FOLDER); return

    IMG_HEIGHT = args.height
    print('Building index...')
    ONLY_MODE = bool(args.only)
    if args.only:
        # Bypass ranked_candidates.csv — scan folder directly for these pots
        only_set = set(args.only)
        pat_only = re.compile(r'pot_number(\d+)\.0_', re.IGNORECASE)
        pots_only = {}
        for f in sorted(FOLDER.iterdir()):
            if not f.is_file(): continue
            if f.suffix.lower() not in ('.jpg','.jpeg','.png','.tif','.tiff'): continue
            m = pat_only.search(f.name)
            if m and m.group(1) in only_set and m.group(1) not in pots_only:
                pots_only[m.group(1)] = f
        POTS = sorted(pots_only.items(), key=lambda x: x[0])
        print(f'Filtered to {len(POTS)} pots (--only)')
    else:
        POTS = build_index(FOLDER)
        print(f'Found {len(POTS)} pots')

    # Build all-images lookup for multi-view display
    pat_multi = re.compile(r'pot_number(\d+)\.0_url\.img_(\d+)', re.IGNORECASE)
    from collections import defaultdict
    pot_file_groups = defaultdict(list)
    for f in FOLDER.iterdir():
        if f.is_file() and f.suffix.lower() in ('.jpg','.jpeg','.png','.tif','.tiff'):
            m = pat_multi.search(f.name)
            if m:
                pot_file_groups[m.group(1)].append((int(m.group(2)), f))
    for pot_num, entries in pot_file_groups.items():
        ALL_POT_FILES[pot_num] = [f for _, f in sorted(entries)]

    REJECTIONS.update(load_rejections())
    rejected = sum(1 for k, v in REJECTIONS.items() if k != '__progress__' and v)
    progress = REJECTIONS.get('__progress__', 0)
    print(f'{rejected} existing rejections, resuming from pot {progress+1}')

    url = f'http://localhost:{args.port}'
    print(f'Opening {url}  (Ctrl-C to quit)')
    print('Controls: → keep  |  click image or R = reject  |  ← go back\n')
    threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    server = HTTPServer(('localhost', args.port), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print(f'\nStopped. {rejected}/{len(POTS)} rejected.')

if __name__ == '__main__':
    main()
