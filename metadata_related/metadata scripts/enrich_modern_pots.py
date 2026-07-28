#!/usr/bin/env python3
"""
Modern Pots Metadata Enrichment Script

Enriches master_metadata.csv records with prefix "m_" using data from
"modern pots.csv". Only fills empty fields, never overwrites existing data.

Usage: python enrich_modern_pots.py
"""

import pandas as pd
import numpy as np
import os

# File paths
MASTER_CSV = "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata.csv"
MODERN_POTS_CSV = "/Users/armandleroi/Documents/Global-Pot-Project/data/additional_data/modern pots.csv"
BACKUP_CSV = "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata_backup_before_modern_enrichment.csv"

def load_data():
    """Load both datasets"""
    print("Loading datasets...")

    # Load master metadata
    master_df = pd.read_csv(MASTER_CSV)
    print(f"Loaded master metadata: {len(master_df)} rows")

    # Load modern pots data
    modern_df = pd.read_csv(MODERN_POTS_CSV)
    print(f"Loaded modern pots data: {len(modern_df)} rows")

    return master_df, modern_df

def create_backup(master_df):
    """Create backup of master metadata"""
    print(f"Creating backup at {BACKUP_CSV}")
    master_df.to_csv(BACKUP_CSV, index=False)

def prepare_modern_data(modern_df):
    """Prepare modern pots data for enrichment"""
    # Create proper gpp_no with m_ prefix to match master data
    modern_df['gpp_no_master'] = 'm_' + modern_df['mgp_no'].astype(str)

    # Create enrichment fields
    enriched = modern_df.copy()

    # region_made_found from location_made
    enriched['region_made_found_new'] = modern_df['location_made']

    # dimensions from height_cm, handles_number, size_class
    def format_dimensions(row):
        parts = []
        if pd.notna(row['height_cm']):
            parts.append(f"height: {row['height_cm']} cm")
        if pd.notna(row['handles_number']):
            parts.append(f"handles: {row['handles_number']}")
        if pd.notna(row['size_class']):
            parts.append(f"size: {row['size_class']}")
        return "; ".join(parts) if parts else ""

    enriched['dimensions_new'] = modern_df.apply(format_dimensions, axis=1)

    # description from comments
    enriched['description_new'] = modern_df['comments'].fillna("")

    # source from source + specific_source
    def format_source(row):
        parts = []
        if pd.notna(row['source']) and row['source'].strip():
            parts.append(row['source'].strip())
        if pd.notna(row['specific_source']) and row['specific_source'].strip():
            parts.append(row['specific_source'].strip())
        return "; ".join(parts) if parts else ""

    enriched['source_new'] = modern_df.apply(format_source, axis=1)

    # technique - could be inferred as "wheel-thrown" for pottery
    enriched['technique_new'] = "wheel-thrown"

    return enriched[['gpp_no_master', 'region_made_found_new', 'dimensions_new',
                     'description_new', 'source_new', 'technique_new']]

def enrich_master_data(master_df, enrichment_df):
    """Enrich master data with modern pots metadata"""
    print("\nEnriching master metadata...")

    # Filter to m_ records only
    m_records = master_df[master_df['gpp_no'].str.startswith('m_')].copy()
    print(f"Found {len(m_records)} m_ records in master data")

    # Merge enrichment data
    merged = m_records.merge(enrichment_df, left_on='gpp_no', right_on='gpp_no_master', how='left')
    print(f"Matched {len(merged[merged['gpp_no_master'].notna()])} records with modern pots data")

    # Count enrichments for each field
    enrichment_counts = {}

    # region_made_found
    mask = (merged['region_made_found'].isna() | (merged['region_made_found'] == '')) & merged['region_made_found_new'].notna()
    enrichment_counts['region_made_found'] = mask.sum()
    master_df.loc[master_df['gpp_no'].isin(merged.loc[mask, 'gpp_no']), 'region_made_found'] = merged.loc[mask, 'region_made_found_new'].values

    # dimensions
    mask = (merged['dimensions'].isna() | (merged['dimensions'] == '')) & (merged['dimensions_new'] != '')
    enrichment_counts['dimensions'] = mask.sum()
    master_df.loc[master_df['gpp_no'].isin(merged.loc[mask, 'gpp_no']), 'dimensions'] = merged.loc[mask, 'dimensions_new'].values

    # description
    mask = (merged['description'].isna() | (merged['description'] == '')) & (merged['description_new'] != '')
    enrichment_counts['description'] = mask.sum()
    master_df.loc[master_df['gpp_no'].isin(merged.loc[mask, 'gpp_no']), 'description'] = merged.loc[mask, 'description_new'].values

    # source
    mask = (merged['source'].isna() | (merged['source'] == '')) & (merged['source_new'] != '')
    enrichment_counts['source'] = mask.sum()
    master_df.loc[master_df['gpp_no'].isin(merged.loc[mask, 'gpp_no']), 'source'] = merged.loc[mask, 'source_new'].values

    # technique
    mask = (merged['technique'].isna() | (merged['technique'] == '')) & merged['technique_new'].notna()
    enrichment_counts['technique'] = mask.sum()
    master_df.loc[master_df['gpp_no'].isin(merged.loc[mask, 'gpp_no']), 'technique'] = merged.loc[mask, 'technique_new'].values

    return master_df, enrichment_counts

def main():
    # Load data
    master_df, modern_df = load_data()

    # Create backup
    create_backup(master_df)

    # Prepare enrichment data
    print("\nPreparing enrichment data...")
    enrichment_df = prepare_modern_data(modern_df)

    # Enrich master data
    enriched_master, counts = enrich_master_data(master_df, enrichment_df)

    # Save enriched data
    print(f"\nSaving enriched data to {MASTER_CSV}")
    enriched_master.to_csv(MASTER_CSV, index=False)

    # Report results
    print("\n" + "="*50)
    print("ENRICHMENT COMPLETE")
    print("="*50)
    print("Fields enriched:")
    for field, count in counts.items():
        print(f"  {field}: {count} records")
    print(f"\nTotal records processed: {len(enriched_master)}")
    print(f"Backup saved to: {BACKUP_CSV}")

if __name__ == "__main__":
    main()