#!/usr/bin/env python3
"""
view_multiples.py — Browse pots with multiple images side by side.

Usage:
    python scripts/view_multiples.py <folder> [--per-page N] [--port PORT]

Opens a local web browser showing pots grouped by pot_number,
all images for each pot displayed side by side in img_N order.
Navigate with Prev / Next buttons.

Default: 20 pots per page, port 8765.
"""

import argparse
import os
import re
import threading
import webbrowser
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

FOLDER = None
POTS = []       # list of (pot_number, [sorted img paths])
PER_PAGE = 20
IMG_HEIGHT = 400


def build_index(folder: Path) -> list:
    pat = re.compile(r'pot_number(\d+)\.0_url\.img_(\d+)', re.IGNORECASE)
    groups = defaultdict(list)
    for f in folder.iterdir():
        if f.is_file() and f.suffix.lower() in ('.jpg', '.jpeg', '.png', '.tif', '.tiff'):
            m = pat.search(f.name)
            if m:
                pot_num = int(m.group(1))
                img_n = int(m.group(2))
                groups[pot_num].append((img_n, f))
    # Sort pots by pot_number; sort images within each pot by img_N
    result = []
    for pot_num in sorted(groups):
        imgs = [f for _, f in sorted(groups[pot_num])]
        result.append((pot_num, imgs))
    return result


def render_page(page: int) -> str:
    total = len(POTS)
    total_pages = max(1, (total + PER_PAGE - 1) // PER_PAGE)
    page = max(0, min(page, total_pages - 1))
    start = page * PER_PAGE
    slice_ = POTS[start:start + PER_PAGE]

    rows = []
    for pot_num, imgs in slice_:
        img_tags = ''.join(
            f'<div style="text-align:center;margin:4px">'
            f'<img src="/img?path={imgs[i]}" height="{IMG_HEIGHT}" style="border:1px solid #ccc">'
            f'<div style="font-size:11px;color:#666">img_{i+3 if len(imgs)>1 else ""}</div>'
            f'</div>'
            for i in range(len(imgs))
        )
        # Get the actual img_N values from filenames for labels
        pat = re.compile(r'img_(\d+)', re.IGNORECASE)
        img_tags = ''
        for f in imgs:
            m = pat.search(f.name)
            label = f'img_{m.group(1)}' if m else f.name
            img_tags += (
                f'<div style="text-align:center;margin:4px">'
                f'<img src="/img?path={f}" height="{IMG_HEIGHT}" '
                f'style="border:1px solid #ccc;cursor:pointer" '
                f'title="{f.name}">'
                f'<div style="font-size:11px;color:#666">{label}</div>'
                f'</div>'
            )

        rows.append(
            f'<div style="margin-bottom:24px;padding:12px;background:#f9f9f9;border-radius:6px">'
            f'<div style="font-weight:bold;margin-bottom:8px;font-family:monospace">'
            f'bapd_{pot_num} &nbsp; <span style="font-weight:normal;color:#888">'
            f'({len(imgs)} image{"s" if len(imgs)>1 else ""})</span></div>'
            f'<div style="display:flex;flex-wrap:wrap;gap:4px">{img_tags}</div>'
            f'</div>'
        )

    nav_prev = (f'<a href="/?page={page-1}" style="{nav_style}">&#8592; Prev</a>'
                if page > 0 else f'<span style="{nav_style_disabled}">&#8592; Prev</span>')
    nav_next = (f'<a href="/?page={page+1}" style="{nav_style}">Next &#8594;</a>'
                if page < total_pages - 1 else f'<span style="{nav_style_disabled}">Next &#8594;</span>')

    return f"""<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>GPP Multiples Viewer</title>
  <style>body{{font-family:sans-serif;margin:20px;background:#fff}}
  a{{color:#0066cc}}</style>
</head>
<body>
  <h2 style="margin-bottom:4px">GPP Multiples Viewer</h2>
  <div style="color:#666;margin-bottom:16px">
    {total} pots &nbsp;|&nbsp; Page {page+1} of {total_pages}
    &nbsp;|&nbsp; Showing pots {start+1}–{min(start+PER_PAGE, total)}
  </div>
  <div style="margin-bottom:16px">{nav_prev} &nbsp; {nav_next}</div>
  {''.join(rows)}
  <div style="margin-top:16px">{nav_prev} &nbsp; {nav_next}</div>
</body>
</html>"""


nav_style = ("display:inline-block;padding:6px 16px;background:#0066cc;"
             "color:white;text-decoration:none;border-radius:4px")
nav_style_disabled = ("display:inline-block;padding:6px 16px;background:#ccc;"
                      "color:#888;border-radius:4px")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # silence request logs

    def do_GET(self):
        parsed = urlparse(self.path)

        if parsed.path == '/img':
            # Serve image file
            params = parse_qs(parsed.query)
            path = Path(params.get('path', [''])[0])
            if path.is_file() and path.suffix.lower() in ('.jpg', '.jpeg', '.png', '.tif', '.tiff'):
                data = path.read_bytes()
                ext = path.suffix.lower().lstrip('.')
                ctype = 'image/jpeg' if ext in ('jpg', 'jpeg') else f'image/{ext}'
                self.send_response(200)
                self.send_header('Content-Type', ctype)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send_response(404)
                self.end_headers()

        elif parsed.path == '/' or parsed.path == '':
            params = parse_qs(parsed.query)
            page = int(params.get('page', ['0'])[0])
            html = render_page(page).encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', str(len(html)))
            self.end_headers()
            self.wfile.write(html)

        else:
            self.send_response(404)
            self.end_headers()


def main():
    global FOLDER, POTS, PER_PAGE

    parser = argparse.ArgumentParser(description='Browse multi-image pots side by side.')
    parser.add_argument('folder', type=Path, help='Folder containing pot_number images')
    parser.add_argument('--per-page', type=int, default=20, help='Pots per page (default 20)')
    parser.add_argument('--port', type=int, default=8765, help='Local port (default 8765)')
    parser.add_argument('--height', type=int, default=400, help='Image height in px (default 400)')
    args = parser.parse_args()

    global IMG_HEIGHT
    IMG_HEIGHT = args.height
    FOLDER = args.folder.resolve()
    PER_PAGE = args.per_page

    if not FOLDER.is_dir():
        print(f"Error: '{FOLDER}' is not a directory")
        return

    print(f"Building index from {FOLDER}...")
    POTS = build_index(FOLDER)
    print(f"Found {len(POTS)} pots")

    url = f"http://localhost:{args.port}"
    print(f"Opening {url}  (Ctrl-C to quit)\n")
    threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    server = HTTPServer(('localhost', args.port), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print('\nStopped.')


if __name__ == '__main__':
    main()
