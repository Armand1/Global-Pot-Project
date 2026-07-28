"""Mark manifest rows as mask_status='exclude' for gpp_nos with sample=0
in greek_profiling_sample.csv. Only fills empty mask_status (preserves
prior accept/reject decisions). Writes mask_date = today.
"""
from __future__ import annotations

import csv
import shutil
from datetime import date
from pathlib import Path

ROOT = Path('/Users/armandleroi/Documents/Global-Pot-Project')
MANIFEST = ROOT / 'main_data' / 'originals_manifest.csv'
SAMPLE = ROOT / 'analysis_related' / 'greek_profiling_sample.csv'

def load_excludes(path: Path) -> set[str]:
    excl = set()
    with open(path, newline='') as f:
        for row in csv.DictReader(f):
            if row.get('sample', '').strip() == '0':
                gpp = row.get('gpp_no', '').strip()
                if gpp:
                    excl.add(gpp)
    return excl

def main() -> None:
    excludes = load_excludes(SAMPLE)
    print(f'sample=0 gpp_nos: {len(excludes)}')

    with open(MANIFEST, newline='') as f:
        reader = csv.DictReader(f)
        fieldnames = list(reader.fieldnames)
        rows = list(reader)

    for col in ('mask_status', 'mask_date'):
        if col not in fieldnames:
            fieldnames.append(col)

    today = date.today().isoformat()
    n_new = n_skip_existing = n_not_in_manifest = 0
    seen = set()
    for row in rows:
        gpp = row.get('gpp_no', '')
        if gpp in excludes:
            seen.add(gpp)
            if row.get('mask_status', '').strip():
                n_skip_existing += 1
            else:
                row['mask_status'] = 'exclude'
                row['mask_date'] = today
                n_new += 1
    n_not_in_manifest = len(excludes - seen)

    backup = MANIFEST.with_suffix('.csv.bak')
    shutil.copy2(MANIFEST, backup)
    print(f'backup: {backup}')

    with open(MANIFEST, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f'marked exclude:       {n_new}')
    print(f'skipped (had status): {n_skip_existing}')
    print(f'not in manifest:      {n_not_in_manifest}')

if __name__ == '__main__':
    main()
