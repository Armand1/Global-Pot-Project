#!/usr/bin/env python3
"""
select_multiples.py — Select the best image for each pot, one pot at a time.

Usage:
    python scripts/select_multiples.py <folder> [--port PORT] [--height PX]

One pot is shown at a time.
  - Click an image  → selects it and advances to the next pot
  - Press → or click Next (without clicking an image) → records "none" and advances
  - Press ← or click Prev → go back (does not change the previous decision)
  - Keyboard shortcut: 1,2,3... selects image by position

Selections are saved to <folder>/selections.json after every action.
Resume safely across sessions — already-decided pots are skipped by default.

When done, export with:
    python scripts/select_multiples.py <folder> --export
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
POTS = []           # list of (pot_number_str, [sorted Path images])
IMG_HEIGHT = 420
SELECTIONS = {}     # pot_number_str -> filename or "none"
SELECTIONS_FILE = None

# ── Index ─────────────────────────────────────────────────────────────────────

def build_index(folder: Path) -> list:
    pat = re.compile(r'pot_number(\d+)\.0_url\.img_(\d+)', re.IGNORECASE)
    groups = defaultdict(list)
    for f in sorted(folder.iterdir()):
        if f.is_file() and f.suffix.lower() in ('.jpg', '.jpeg', '.png', '.tif', '.tiff'):
            m = pat.search(f.name)
            if m:
                groups[m.group(1)].append((int(m.group(2)), f))
    return [(k, [f for _, f in sorted(v)]) for k, v in sorted(groups.items(), key=lambda x: int(x[0]))]

# ── Persistence ───────────────────────────────────────────────────────────────

def load_selections():
    if SELECTIONS_FILE.exists():
        with open(SELECTIONS_FILE) as f:
            return json.load(f)
    return {}

def save_selections():
    with open(SELECTIONS_FILE, 'w') as f:
        json.dump(SELECTIONS, f, indent=2)

# ── Page renderer ─────────────────────────────────────────────────────────────

def render_pot(idx: int) -> str:
    total = len(POTS)
    decided = sum(1 for v in SELECTIONS.values() if v)
    pct = int(100 * decided / total) if total else 0

    if idx < 0 or idx >= total:
        return f'<html><body><h2>All done — {decided}/{total} decided.</h2></body></html>'

    pot_num, imgs = POTS[idx]
    sel = SELECTIONS.get(pot_num)

    # Image cards
    cards = ''
    for i, f in enumerate(imgs):
        m = re.search(r'img_(\d+)', f.name, re.IGNORECASE)
        label = f'img_{m.group(1)}' if m else f.name
        is_sel = sel == f.name
        ring = '4px solid #28a745' if is_sel else '3px solid transparent'
        cards += f'''
        <div style="text-align:center;margin:6px">
          <div style="position:relative;display:inline-block">
            <img src="/img?path={f}" height="{IMG_HEIGHT}"
                 style="border:{ring};border-radius:6px;cursor:pointer;display:block"
                 onclick="choose('{f.name}')"
                 title="{f.name}">
            {"<div style='position:absolute;top:6px;right:6px;background:#28a745;color:white;padding:2px 8px;border-radius:3px;font-weight:bold'>✓</div>" if is_sel else ""}
          </div>
          <div style="font-size:12px;color:#666;margin-top:4px">{label} &nbsp; <kbd>{i+1}</kbd></div>
        </div>'''

    sel_info = ''
    if sel == 'none':
        sel_info = '<span style="background:#dc3545;color:white;padding:3px 10px;border-radius:4px;font-size:13px">✗ marked: none suitable</span>'
    elif sel:
        sel_info = f'<span style="background:#28a745;color:white;padding:3px 10px;border-radius:4px;font-size:13px">✓ selected: {sel}</span>'

    prev_url = f'/?idx={idx-1}' if idx > 0 else None
    next_url = f'/?idx={idx+1}'
    prev_url_js = prev_url or ''

    prev_btn = f'<a href="{prev_url}" style="{BTN}background:#888;">&#8592; Prev</a>' if prev_url else f'<span style="{BTN}background:#ccc;color:#aaa">&#8592; Prev</span>'
    next_label = 'None &amp; Next &#8594;' if not sel else 'Next &#8594;'
    next_style = BTN + ("background:#dc3545;" if not sel else "background:#0066cc;")
    undo_btn = '<button onclick="undo()" style="padding:3px 10px;background:#888;color:white;border:none;border-radius:4px;cursor:pointer;font-size:12px">Undo</button>' if sel else ''

    return f'''<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>GPP Select — {pot_num}</title>
  <style>
    body {{font-family:sans-serif;margin:20px;background:#fff}}
    kbd {{background:#eee;border:1px solid #ccc;border-radius:3px;padding:1px 5px;font-size:11px}}
  </style>
</head>
<body>
  <!-- Progress bar -->
  <div style="margin-bottom:10px;display:flex;align-items:center;gap:12px">
    <span style="font-size:13px;color:#555"><strong>{decided}/{total}</strong> decided &nbsp; {pct}%</span>
    <div style="flex:1;max-width:300px;background:#ddd;border-radius:4px;height:10px">
      <div style="width:{pct}%;background:#28a745;border-radius:4px;height:10px"></div>
    </div>
    <span style="font-size:12px;color:#999">pot {idx+1} of {total}</span>
  </div>

  <!-- Pot header -->
  <div style="display:flex;align-items:center;gap:16px;margin-bottom:14px;flex-wrap:wrap">
    <span style="font-size:18px;font-weight:bold;font-family:monospace">bapd_{pot_num}</span>
    <span style="color:#888;font-size:14px">{len(imgs)} images</span>
    {sel_info}
    {undo_btn}
  </div>

  <!-- Images -->
  <div style="display:flex;flex-wrap:wrap;gap:8px;margin-bottom:20px">
    {cards}
  </div>

  <!-- Nav -->
  <div style="display:flex;gap:10px;align-items:center">
    {prev_btn}
    <a href="javascript:void(0)" onclick="noneAndNext()" style="{next_style}text-decoration:none">{next_label}</a>
    <span style="font-size:12px;color:#999;margin-left:8px">← → arrow keys also work</span>
  </div>

  <script>
    const nextUrl = "{next_url}";
    const potNum  = "{pot_num}";
    const prevUrl = "{prev_url_js}";

    function choose(filename) {{
      fetch('/select', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{pot: potNum, file: filename}})
      }}).then(() => window.location = nextUrl);
    }}

    function noneAndNext() {{
      fetch('/select', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{pot: potNum, file: 'none'}})
      }}).then(() => window.location = nextUrl);
    }}

    function undo() {{
      fetch('/select', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{pot: potNum, file: ''}})
      }}).then(() => location.reload());
    }}

    document.addEventListener('keydown', e => {{
      if (e.key === 'ArrowRight') noneAndNext();
      else if (e.key === 'ArrowLeft' && prevUrl) window.location = prevUrl;
      else if (e.key >= '1' && e.key <= '9') {{
        const i = parseInt(e.key) - 1;
        const imgs = document.querySelectorAll('img[onclick]');
        if (i < imgs.length) imgs[i].click();
      }}
    }});
  </script>
</body>
</html>'''

BTN = "display:inline-block;padding:8px 18px;color:white;text-decoration:none;border-radius:4px;font-size:14px;cursor:pointer;"

# ── HTTP Handler ──────────────────────────────────────────────────────────────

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
            # Default to first undecided pot
            if 'idx' in params:
                idx = int(params['idx'][0])
            else:
                decided_keys = set(SELECTIONS.keys())
                idx = next((i for i, (p, _) in enumerate(POTS) if p not in decided_keys), 0)
            html = render_pot(idx).encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', str(len(html)))
            self.end_headers()
            self.wfile.write(html)

        else:
            self.send_response(404); self.end_headers()

    def do_POST(self):
        if self.path == '/select':
            length = int(self.headers.get('Content-Length', 0))
            body = json.loads(self.rfile.read(length))
            pot, fname = body.get('pot',''), body.get('file','')
            if pot:
                if fname:
                    SELECTIONS[pot] = fname
                else:
                    SELECTIONS.pop(pot, None)
                save_selections()
            resp = json.dumps({'ok': True}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)
        else:
            self.send_response(404); self.end_headers()

# ── Export ────────────────────────────────────────────────────────────────────

def export(folder: Path):
    sel_file = folder / 'selections.json'
    if not sel_file.exists():
        print('No selections.json found.'); return
    with open(sel_file) as f:
        selections = json.load(f)

    intake_dir = folder.parent / 'for_intake'
    rejected_dir = folder.parent / 'rejected_no_suitable_image'
    intake_dir.mkdir(exist_ok=True)
    rejected_dir.mkdir(exist_ok=True)

    pat = re.compile(r'pot_number(\d+)\.0_')
    copied = rejected = skipped = 0

    for pot_num, choice in selections.items():
        if choice == 'none':
            for f in folder.iterdir():
                m = pat.search(f.name)
                if m and m.group(1) == pot_num:
                    shutil.move(str(f), rejected_dir / f.name)
            rejected += 1
        elif choice:
            src = folder / choice
            if src.exists():
                new_name = f'bapd_{pot_num}.jpg'
                shutil.copy2(src, intake_dir / new_name)
                copied += 1
            else:
                print(f'  MISSING: {choice}'); skipped += 1

    undecided = sum(1 for p, _ in build_index(folder) if p not in selections)
    print(f'Copied to for_intake/ (renamed bapd_): {copied}')
    print(f'Moved to rejected_no_suitable_image/:  {rejected} pots')
    print(f'Still undecided:                       {undecided} pots')
    if skipped:
        print(f'Skipped (file missing):                {skipped}')

# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    global FOLDER, POTS, IMG_HEIGHT, SELECTIONS, SELECTIONS_FILE

    parser = argparse.ArgumentParser()
    parser.add_argument('folder', type=Path)
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--height', type=int, default=420)
    parser.add_argument('--export', action='store_true')
    args = parser.parse_args()

    FOLDER = args.folder.resolve()
    if not FOLDER.is_dir():
        print(f"Error: '{FOLDER}' is not a directory"); return

    SELECTIONS_FILE = FOLDER / 'selections.json'

    if args.export:
        export(FOLDER); return

    IMG_HEIGHT = args.height
    print('Building index...')
    POTS = build_index(FOLDER)
    print(f'Found {len(POTS)} pots')

    SELECTIONS.update(load_selections())
    decided = sum(1 for v in SELECTIONS.values() if v)
    print(f'Loaded {decided} existing selections')

    url = f'http://localhost:{args.port}'
    print(f'Opening {url}  (Ctrl-C to quit)\n')
    threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    server = HTTPServer(('localhost', args.port), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print(f'\nStopped. {sum(1 for v in SELECTIONS.values() if v)}/{len(POTS)} decided.')

if __name__ == '__main__':
    main()
