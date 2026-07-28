#!/usr/bin/env python3
"""
Convert Global Pot Project CSV to JavaScript data file
"""

import csv
import json
import sys
from pathlib import Path

def convert_csv_to_js(csv_path, manifest_path, js_path, max_records=None):
    """Convert CSV metadata + manifest to JavaScript data file"""

    data = []

    print(f"Reading metadata from: {csv_path}")
    print(f"Reading manifest from: {manifest_path}")

    # First, read manifest data
    manifest_data = {}
    try:
        with open(manifest_path, 'r', encoding='utf-8') as manifestfile:
            manifest_reader = csv.DictReader(manifestfile)
            for row in manifest_reader:
                gpp_no = row.get('gpp_no', '').strip()
                if gpp_no:
                    manifest_data[gpp_no] = {
                        'mask_status': row.get('mask_status', ''),
                        'mask_date': row.get('mask_date', ''),
                        'profile_present': row.get('profile_present', ''),
                        'clean_present': row.get('clean_present', '')
                    }
        print(f"Loaded manifest data for {len(manifest_data)} pots")
    except FileNotFoundError:
        print(f"Warning: Manifest file not found at {manifest_path}")
        print("Continuing without manifest data...")

    # Now read metadata and merge with manifest
    try:
        with open(csv_path, 'r', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)

            count = 0
            for row in reader:
                # Only include rows with gpp_no (image filename will be gpp_no + .jpg/.jpeg)
                gpp_no = row.get('gpp_no', '').strip()
                if gpp_no:
                    # Create minimal record with only essential fields for viewer
                    essential_fields = [
                        'gpp_no', 'collection', 'culture_general', 'culture_specific',
                        'region_made_found', 'date_earliest', 'date_latest', 'object_type'
                    ]

                    clean_row = {}
                    for field in essential_fields:
                        value = row.get(field, '')
                        clean_row[field] = str(value).strip().strip('"') if value else ''

                    # Merge in manifest data if available
                    if gpp_no in manifest_data:
                        manifest_info = manifest_data[gpp_no]
                        clean_row['manifest_mask_status'] = manifest_info['mask_status']
                        clean_row['manifest_mask_date'] = manifest_info['mask_date']
                    else:
                        clean_row['manifest_mask_status'] = ''
                        clean_row['manifest_mask_date'] = ''

                    data.append(clean_row)
                    count += 1

                    if max_records and count >= max_records:
                        break

                    if count % 1000 == 0:
                        print(f"Processed {count} records...")

        print(f"Total records processed: {len(data)}")

        # Write JavaScript file
        with open(js_path, 'w', encoding='utf-8') as jsfile:
            jsfile.write('// Global Pot Project Data\n')
            jsfile.write('// Auto-generated from CSV\n\n')
            jsfile.write('const POT_DATA = ')
            json.dump(data, jsfile, indent=2, ensure_ascii=False)
            jsfile.write(';\n\n')
            jsfile.write('// Data loaded\n')
            jsfile.write(f'console.log("Loaded {len(data)} pottery records");\n')

        print(f"JavaScript data written to: {js_path}")
        return len(data)

    except FileNotFoundError:
        print(f"Error: Metadata CSV file not found: {csv_path}")
        return 0
    except Exception as e:
        print(f"Error processing files: {e}")
        return 0

if __name__ == "__main__":
    csv_file = "/Users/armandleroi/Documents/Global-Pot-Project/main_data/master_metadata.csv"
    manifest_file = "/Users/armandleroi/Documents/Global-Pot-Project/main_data/originals_manifest.csv"
    js_file = "/Users/armandleroi/Documents/Global-Pot-Project/originals_image_related/originals_viewer/pot_data.js"

    # Convert all records with manifest data
    records = convert_csv_to_js(csv_file, manifest_file, js_file, max_records=None)

    if records > 0:
        print(f"\nSuccess! Converted {records} records to JavaScript.")
        print(f"Include this file in your HTML with:")
        print(f'<script src="pot_data.js"></script>')
    else:
        print("Failed to convert CSV to JavaScript")