#!/usr/bin/env python3
"""
Met Museum Date Range Fixer

Fixes the collapsed date ranges in met_nyc items by re-scraping from Met's API.
Many items currently have identical date_earliest and date_latest values when
they should be proper ranges.

Usage: python met_date_fixer.py
"""

import csv
import requests
import time
import re
import random
from pathlib import Path

# Paths
REPO_ROOT = Path(__file__).parent.parent
META_PATH = REPO_ROOT / 'data/master_metadata.csv'
DATES_OUT_PATH = REPO_ROOT / 'data/met_scraped_dates.csv'
LOG_PATH = REPO_ROOT / 'data/met_date_fixes.log'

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
                return response.json()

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


def parse_met_dates(obj_data):
    """Extract proper date range from Met object data."""
    # Met API provides several date fields:
    # objectBeginDate, objectEndDate (numeric years)
    # objectDate (descriptive string)

    begin_date = obj_data.get('objectBeginDate')
    end_date = obj_data.get('objectEndDate')
    date_string = obj_data.get('objectDate', '')

    # Handle missing or zero dates
    if not begin_date or begin_date == 0:
        begin_date = None
    if not end_date or end_date == 0:
        end_date = None

    # If we have numeric dates, use them
    if begin_date is not None and end_date is not None:
        return begin_date, end_date

    # Try to parse from date string if numeric dates missing
    if date_string:
        # Look for patterns like "1882–1889", "ca. 1890", "19th century"
        range_match = re.search(r'(\d{4})[–-](\d{4})', date_string)
        if range_match:
            return int(range_match.group(1)), int(range_match.group(2))

        single_match = re.search(r'\b(\d{4})\b', date_string)
        if single_match:
            year = int(single_match.group(1))
            return year, year

    return None, None

def load_done_ids(log_path):
    """Parse log file for already-processed gpp_nos (FIXED, OK, ERROR, WARNING)."""
    done = set()
    if not log_path.exists():
        return done
    with open(log_path) as f:
        for line in f:
            for prefix in ("FIXED:", "OK:", "ERROR:", "WARNING:"):
                if line.startswith(prefix):
                    parts = line.split()
                    if len(parts) >= 2:
                        done.add(parts[1])  # gpp_no is second token
                    break
    return done


def main():
    print("Met Museum Date Range Fixer")
    print("============================")

    import shutil

    # Load already-processed IDs for resume
    done_ids = load_done_ids(LOG_PATH)
    print(f"Already processed (resuming): {len(done_ids)}")

    # Load metadata
    print(f"Loading metadata from {META_PATH}")

    met_rows = []

    with open(META_PATH, newline='') as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get('collection') == 'met_nyc':
                met_rows.append(row)

    todo = [r for r in met_rows if r['gpp_no'] not in done_ids]
    print(f"Found {len(met_rows)} Met items total, {len(todo)} remaining")

    # Open output CSV for appending scraped dates
    dates_file_exists = DATES_OUT_PATH.exists()
    dates_out = open(DATES_OUT_PATH, 'a', newline='')
    dates_writer = csv.DictWriter(dates_out, fieldnames=['gpp_no', 'date_earliest', 'date_latest'])
    if not dates_file_exists:
        dates_writer.writeheader()

    # Process Met items
    fixed_count = 0
    error_count = 0

    with open(LOG_PATH, 'a') as log:  # append to preserve prior progress
        if not done_ids:
            log.write("Met Date Fix Log\n================\n\n")

        try:
            for i, row in enumerate(todo):
                gpp_no = row['gpp_no']
                accession = row['accession_number']
                current_start = row['date_earliest']
                current_end = row['date_latest']

                print(f"Processing {i+1}/{len(todo)}: {gpp_no} ({accession})")

                # Get object using direct access via gpp_no
                obj_data = get_met_object_by_gpp_no(gpp_no)
                if not obj_data:
                    print(f"  ❌ Object not found")
                    log.write(f"ERROR: {gpp_no} ({accession}) - object not found via direct access\n")
                    error_count += 1
                    continue

                # Parse dates
                new_start, new_end = parse_met_dates(obj_data)

                if new_start is None or new_end is None:
                    print(f"  ⚠️  No valid dates found")
                    log.write(f"WARNING: {gpp_no} ({accession}) - no parseable dates in API response\n")
                    error_count += 1
                    continue

                # Write scraped dates to output file (always, regardless of change)
                dates_writer.writerow({'gpp_no': gpp_no, 'date_earliest': new_start, 'date_latest': new_end})
                dates_out.flush()

                if str(new_start) != current_start or str(new_end) != current_end:
                    print(f"  ✅ Updated: {current_start},{current_end} → {new_start},{new_end}")
                    log.write(f"FIXED: {gpp_no} ({accession}) - {current_start},{current_end} → {new_start},{new_end}\n")
                    fixed_count += 1
                else:
                    print(f"  ✅ Already correct: {new_start},{new_end}")
                    log.write(f"OK: {gpp_no} ({accession}) - dates already correct ({new_start},{new_end})\n")

                # Respectful rate limiting - 5-10 seconds between items
                delay = random.uniform(5, 10)
                time.sleep(delay)

        except KeyboardInterrupt:
            print("\nInterrupted — progress saved, safe to resume.")
        finally:
            dates_out.close()

    print(f"\n✅ Complete!")
    print(f"Fixed: {fixed_count}")
    print(f"Errors: {error_count}")
    print(f"Scraped dates: {DATES_OUT_PATH}")
    print(f"Log: {LOG_PATH}")

if __name__ == '__main__':
    main()