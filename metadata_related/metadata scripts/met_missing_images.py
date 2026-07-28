#!/usr/bin/env python3
"""
Met Museum Missing Images Scraper

Downloads the 88 missing Met images identified in the metadata vs manifest analysis.
Uses the Met Museum API to find and download primary images.

Usage: python met_missing_images.py
"""

import csv
import requests
import time
import random
from pathlib import Path
from urllib.parse import urlparse
import hashlib

# Paths
REPO_ROOT = Path(__file__).parent.parent
MISSING_CSV = REPO_ROOT / 'data/met_nyc_missing_from_manifest.csv'
MANIFEST_PATH = REPO_ROOT / 'data/manifests/originals_manifest.csv'

# OneDrive originals folder (auto-detect like pot_server.py)
def find_onedrive_originals():
    """Find the OneDrive originals folder, handling dated mount points."""
    cloud = Path.home() / 'Library/CloudStorage'
    candidates = sorted(cloud.glob('OneDrive-ImperialCollegeLondon*'), reverse=True)
    for mount in candidates:
        originals = mount / 'Global Pot Project  Master/images/originals'
        if originals.is_dir():
            return originals
    # Fallback
    return (cloud / 'OneDrive-ImperialCollegeLondon'
            / 'Global Pot Project  Master/images/originals')

DOWNLOAD_DIR = find_onedrive_originals()
LOG_PATH = REPO_ROOT / 'data/met_missing_images.log'

# Met API endpoint
MET_OBJECT_URL = "https://collectionapi.metmuseum.org/public/collection/v1/objects"

def get_met_object_by_gpp_no(gpp_no):
    """Get Met object directly using object ID extracted from gpp_no."""
    # Extract object ID from gpp_no format (met_XXXXXX → XXXXXX)
    if not gpp_no.startswith('met_'):
        return None

    object_id = gpp_no[4:]  # Remove 'met_' prefix

    # Retry logic for rate limiting
    for attempt in range(3):
        try:
            response = requests.get(f"{MET_OBJECT_URL}/{object_id}", timeout=10)

            # Handle rate limiting with exponential backoff
            if response.status_code == 403:
                wait_time = (2 ** attempt) * 5 + random.uniform(1, 3)
                print(f"    Rate limited, waiting {wait_time:.1f}s (attempt {attempt + 1}/3)")
                time.sleep(wait_time)
                continue

            if response.status_code == 200:
                obj_data = response.json()
                # Check if it has an image
                if obj_data.get('primaryImage'):
                    return object_id, obj_data
                else:
                    return None  # No primary image available

            elif response.status_code == 404:
                return None  # Object doesn't exist

            else:
                response.raise_for_status()

        except Exception as e:
            if attempt == 2:  # Last attempt
                print(f"Object access error for {gpp_no} (ID {object_id}): {e}")
                return None
            else:
                # Wait before retry
                time.sleep(random.uniform(3, 6))

    return None


def download_image(url, filepath):
    """Download image from URL to filepath."""
    try:
        response = requests.get(url, timeout=30, stream=True)
        response.raise_for_status()

        with open(filepath, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)

        return True

    except Exception as e:
        print(f"Download error: {e}")
        return False

def calculate_md5(filepath):
    """Calculate MD5 hash of file."""
    hash_md5 = hashlib.md5()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()

def save_proposed_manifest_entries(new_entries):
    """Save proposed manifest entries to a separate file for review."""
    if not new_entries:
        return

    # Get fieldnames from existing manifest or use defaults
    fieldnames = None
    if MANIFEST_PATH.exists():
        with open(MANIFEST_PATH, newline='') as f:
            reader = csv.DictReader(f)
            fieldnames = list(reader.fieldnames)
    else:
        fieldnames = ['filename', 'path', 'md5', 'size_bytes', 'profile_present',
                     'metadata_present', 'clean_present', 'gpp_no', 'mask_status', 'mask_date']

    # Write proposed entries to review file
    review_path = REPO_ROOT / 'data/met_proposed_manifest_entries.csv'
    with open(review_path, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(new_entries)

    return review_path

def main():
    print("Met Museum Missing Images Scraper")
    print("=================================")

    if not MISSING_CSV.exists():
        print(f"ERROR: Missing CSV file not found: {MISSING_CSV}")
        return

    if not DOWNLOAD_DIR.exists():
        print(f"ERROR: OneDrive originals directory not found: {DOWNLOAD_DIR}")
        return

    print(f"Download directory: {DOWNLOAD_DIR}")

    # Load missing items
    missing_items = []
    with open(MISSING_CSV, newline='') as f:
        reader = csv.DictReader(f)
        missing_items = list(reader)

    print(f"Found {len(missing_items)} missing items to process")

    # Process items
    downloaded_count = 0
    skipped_count = 0
    error_count = 0
    new_manifest_entries = []

    with open(LOG_PATH, 'w') as log:
        log.write("Met Missing Images Download Log\n")
        log.write("===============================\n\n")

        for i, item in enumerate(missing_items):
            gpp_no = item['gpp_no']
            accession = item['accession_number']

            print(f"\nProcessing {i+1}/{len(missing_items)}: {gpp_no} ({accession})")

            # Check if file already exists
            jpg_path = DOWNLOAD_DIR / f"{gpp_no}.jpg"
            jpeg_path = DOWNLOAD_DIR / f"{gpp_no}.jpeg"

            if jpg_path.exists() or jpeg_path.exists():
                print(f"  ✅ Already exists, skipping")
                log.write(f"SKIP: {gpp_no} - file already exists\n")
                skipped_count += 1
                continue

            # Get object using direct access via gpp_no
            result = get_met_object_by_gpp_no(gpp_no)
            if not result:
                print(f"  ❌ Object not found or no image available")
                log.write(f"ERROR: {gpp_no} ({accession}) - not found or no primary image\n")
                error_count += 1
                continue

            object_id, obj_data = result

            # Get primary image URL
            primary_image = obj_data.get('primaryImage')
            if not primary_image:
                print(f"  ❌ No primary image available")
                log.write(f"ERROR: {gpp_no} ({accession}) - no primary image in API response\n")
                error_count += 1
                continue

            # Determine file extension from URL
            parsed_url = urlparse(primary_image)
            url_path = parsed_url.path.lower()
            if '.jpeg' in url_path or '.jpg' in url_path:
                extension = '.jpg'
            else:
                extension = '.jpg'  # Default to .jpg

            filepath = DOWNLOAD_DIR / f"{gpp_no}{extension}"

            # Download image
            print(f"  📥 Downloading from {primary_image}")
            if download_image(primary_image, filepath):
                file_size = filepath.stat().st_size
                file_md5 = calculate_md5(filepath)

                print(f"  ✅ Downloaded: {filepath.name} ({file_size:,} bytes)")
                log.write(f"SUCCESS: {gpp_no} ({accession}) - downloaded {filepath.name} ({file_size:,} bytes)\n")

                # Add to manifest entries
                manifest_entry = {
                    'filename': filepath.name,
                    'path': f"images/originals/{filepath.name}",
                    'md5': file_md5,
                    'size_bytes': str(file_size),
                    'profile_present': '',
                    'metadata_present': '1',  # We have metadata for these items
                    'clean_present': '',
                    'gpp_no': gpp_no,
                    'mask_status': '',
                    'mask_date': ''
                }
                new_manifest_entries.append(manifest_entry)
                downloaded_count += 1

            else:
                print(f"  ❌ Download failed")
                log.write(f"ERROR: {gpp_no} ({accession}) - download failed from {primary_image}\n")
                error_count += 1

            # Respectful rate limiting - 8-15 seconds between items
            delay = random.uniform(8, 15)
            time.sleep(delay)

    # Save proposed manifest entries for review (don't auto-update manifest)
    if new_manifest_entries:
        print(f"\nSaving {len(new_manifest_entries)} proposed manifest entries for review...")
        review_file = save_proposed_manifest_entries(new_manifest_entries)
        print(f"Review proposed entries at: {review_file}")
        print("After review, manually add these entries to the manifest if approved.")

    print(f"\n✅ Complete!")
    print(f"Downloaded: {downloaded_count}")
    print(f"Skipped (already exist): {skipped_count}")
    print(f"Errors: {error_count}")
    print(f"Log: {LOG_PATH}")

if __name__ == '__main__':
    main()