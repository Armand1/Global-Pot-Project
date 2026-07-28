# Pottery Viewer

Visual interface for browsing the Global Pot Project collection.

## How it works

Three components work together:

1. **`pot_data.js`** — a ~24 MB JavaScript file containing all pottery metadata, pre-generated from the master CSV + manifest. Loaded by the browser at startup.
2. **`pot_viewer_working.html`** — the browser interface (filters, image display, QC buttons). Served by the Python server.
3. **`pot_server.py`** — a local HTTP server on port 8888. It does two things:
   - Serves the HTML page and images (images are fetched from OneDrive via `http://localhost:8888/image/<gpp_no>`)
   - Handles Fix Pot / Bad Pot actions by writing `mask_status` and `mask_date` to the manifest CSV

Images are loaded on demand from the OneDrive originals folder. The server **auto-detects** the correct OneDrive mount point at startup (handles dated mounts like `OneDrive-ImperialCollegeLondon (03-04-2026 13:40)` that macOS creates after re-syncs). The chosen path is printed at startup. The server tries `.jpg` first, then `.jpeg`.

Missing images are logged to the terminal as `MISS: <gpp_no>` — useful for spotting sync gaps.

## Quick start

```bash
cd /Users/armandleroi/Documents/Global-Pot-Project/originals_image_related/originals_viewer/
python3 start_viewer.py
```

This starts the server and opens `http://localhost:8888/viewer` in your browser. Stop with Ctrl+C.

Check the terminal output to confirm which OneDrive mount was detected.

## Before first use (or after metadata changes)

Regenerate `pot_data.js` from the latest CSV and manifest:

```bash
cd /Users/armandleroi/Documents/Global-Pot-Project/originals_image_related/originals_viewer/
python3 convert_csv_to_js.py
```

This reads:
- `main_data/master_metadata.csv` — pot attributes (culture, region, shape, dates)
- `main_data/originals_manifest.csv` — mask_status, mask_date, profile_present, clean_present

Takes a minute to run; outputs a ~24 MB `pot_data.js`.

## Browsing

- **Filter** by culture (hierarchical: general → specific), region, object type, and date range
- **Navigate** with Previous / Next buttons or left/right arrow keys
- **Counter** shows current position in filtered set (e.g. "47 / 1,203")

## Quality control

Two buttons write decisions back to `main_data/originals_manifest.csv`:

| Button | Sets `mask_status` | Meaning |
|---|---|---|
| Fix Pot | `fix_pot` | Image needs manual correction |
| Bad Pot | `bad_pot` | Invalid image, remove from pipeline |

Both also write today's date to `mask_date`. The server must be running for these to work.

## Files

| File | Purpose |
|---|---|
| `pot_viewer_working.html` | Browser interface |
| `pot_server.py` | HTTP server — serves HTML, images, and handles QC actions |
| `pot_data.js` | Pottery metadata (auto-generated, ~24 MB) |
| `convert_csv_to_js.py` | Regenerates `pot_data.js` from CSV + manifest |
| `start_viewer.py` | One-click launcher (starts server + opens browser) |

## Troubleshooting

| Problem | Cause | Fix |
|---|---|---|
| "Pottery data not found" | `pot_data.js` missing or stale | Run `python3 convert_csv_to_js.py` |
| "Image not found" for every pot | Server not running | Run `python3 start_viewer.py` |
| Some images missing | OneDrive not fully synced, or wrong mount | Check terminal for `MISS:` lines and the mount path printed at startup |
| Fix/Bad buttons silently fail | Server not running | As above |
| Port 8888 already in use | Previous server still running | Kill it: `lsof -ti:8888 \| xargs kill` |
