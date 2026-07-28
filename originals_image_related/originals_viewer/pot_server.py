#!/usr/bin/env python3
"""
pot_server.py — Backend server for pottery viewer manifest updates.

Handles "Fix Pot" and "Bad Pot" actions by updating the manifest CSV.
Similar to the mask review script but simplified for pottery viewer.
"""

import csv
import datetime
import json
import mimetypes
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse, unquote

# ── Paths ────────────────────────────────────────────────────────────────────

REPO_ROOT = Path.home() / 'Documents/Global-Pot-Project'
MANIFEST_PATH = REPO_ROOT / 'main_data/originals_manifest.csv'
VIEWER_DIR = Path(__file__).parent
def _find_onedrive_originals():
    """Find the OneDrive originals folder, handling dated mount points."""
    cloud = Path.home() / 'Library/CloudStorage'
    candidates = sorted(cloud.glob('OneDrive-ImperialCollegeLondon*'), reverse=True)
    for mount in candidates:
        originals = mount / 'Global Pot Project  Master/images/originals'
        if originals.is_dir():
            return originals
    # Fallback to the default name
    return (cloud / 'OneDrive-ImperialCollegeLondon'
            / 'Global Pot Project  Master/images/originals')

IMAGES_DIR = _find_onedrive_originals()


class PotHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass  # Suppress default HTTP logging

    def do_GET(self):
        if self.path == '/' or self.path == '/viewer':
            self.serve_file(VIEWER_DIR / 'pot_viewer_working.html')
        elif self.path == '/manifest':
            self.serve_manifest()
        elif self.path.startswith('/static/'):
            filename = unquote(self.path[len('/static/'):])
            self.serve_file(VIEWER_DIR / filename)
        elif self.path.startswith('/image/'):
            gpp_no = unquote(self.path[len('/image/'):])
            self.serve_image(gpp_no)
        else:
            # Fallback: serve any file from the viewer directory
            filename = unquote(self.path.lstrip('/'))
            self.serve_file(VIEWER_DIR / filename)

    def serve_manifest(self):
        """Return current mask_status for all flagged pots as {gpp_no: status}."""
        statuses = {}
        try:
            with open(MANIFEST_PATH, newline='') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    gpp_no = row.get('gpp_no', '').strip()
                    status = row.get('mask_status', '').strip()
                    if gpp_no and status:
                        statuses[gpp_no] = status
        except FileNotFoundError:
            pass
        self.send_json_response(statuses)

    def serve_file(self, path):
        path = Path(path)
        if not path.exists():
            self.send_response(404)
            self.end_headers()
            return
        mime_type, _ = mimetypes.guess_type(str(path))
        mime_type = mime_type or 'application/octet-stream'
        data = path.read_bytes()
        self.send_response(200)
        self.send_header('Content-Type', mime_type)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def serve_image(self, gpp_no):
        # Try .jpg then .jpeg
        for ext in ('.jpg', '.jpeg'):
            img_path = IMAGES_DIR / (gpp_no + ext)
            if img_path.exists():
                data = img_path.read_bytes()
                self.send_response(200)
                self.send_header('Content-Type', 'image/jpeg')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
        print(f'  MISS: {gpp_no}')
        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        if self.path == '/flag_pot':
            self.handle_flag_pot()
        else:
            self.send_response(404)
            self.end_headers()

    def handle_flag_pot(self):
        try:
            # Get request data
            content_length = int(self.headers['Content-Length'])
            post_data = self.rfile.read(content_length)
            data = json.loads(post_data.decode('utf-8'))

            gpp_no = data.get('gpp_no', '')
            action = data.get('action', '')  # 'fix' or 'bad'

            if not gpp_no or action not in ['fix', 'bad']:
                self.send_json_response({'success': False, 'error': 'Invalid request'})
                return

            # Update manifest
            success, message = self.update_manifest(gpp_no, action)

            self.send_json_response({
                'success': success,
                'message': message,
                'gpp_no': gpp_no,
                'action': action
            })

        except Exception as e:
            self.send_json_response({'success': False, 'error': str(e)})

    def update_manifest(self, gpp_no, action):
        """Update manifest with pot flagging"""
        if not MANIFEST_PATH.exists():
            return False, f'Manifest not found at {MANIFEST_PATH}'

        today = datetime.date.today().isoformat()
        mask_status = 'fix_pot' if action == 'fix' else 'bad_pot'

        try:
            # Read current manifest
            with open(MANIFEST_PATH, newline='') as f:
                reader = csv.DictReader(f)
                fieldnames = list(reader.fieldnames)
                rows = list(reader)

            # Ensure required columns exist
            if 'mask_status' not in fieldnames:
                fieldnames.append('mask_status')
            if 'mask_date' not in fieldnames:
                fieldnames.append('mask_date')

            # Find and update the specific row
            updated = False
            for row in rows:
                if row.get('gpp_no', '') == gpp_no:
                    row['mask_status'] = mask_status
                    row['mask_date'] = today
                    updated = True
                    break

            if not updated:
                return False, f'Pot {gpp_no} not found in manifest'

            # Write updated manifest
            with open(MANIFEST_PATH, 'w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(rows)

            action_text = 'flagged for manual fix' if action == 'fix' else 'marked as bad pot'
            return True, f'Successfully {action_text}: {gpp_no}'

        except Exception as e:
            return False, f'Error updating manifest: {str(e)}'

    def send_json_response(self, data):
        response = json.dumps(data).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Access-Control-Allow-Origin', '*')  # Allow requests from file:// protocol
        self.send_header('Access-Control-Allow-Methods', 'POST')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()
        self.wfile.write(response)

    def do_OPTIONS(self):
        # Handle CORS preflight requests
        self.send_response(200)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'POST')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()


def main():
    port = 8888

    print(f'Pottery Viewer Server')
    print(f'Manifest: {MANIFEST_PATH}')
    print(f'Images:   {IMAGES_DIR}')
    print(f'Starting server on port {port}...')
    print(f'Server: http://localhost:{port}')
    print('Press Ctrl+C to stop\n')

    if not MANIFEST_PATH.exists():
        print(f'WARNING: Manifest file not found at {MANIFEST_PATH}')
        print('Server will start but updates will fail until manifest is available.\n')

    server = HTTPServer(('localhost', port), PotHandler)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print('\nServer stopped.')


if __name__ == '__main__':
    main()