"""Fix `period_general = 'iron-age'` -> 'iron_age' in master_metadata.csv.

Three rows carry a hyphen where the controlled vocabulary uses an underscore.
Every build filters on `period_general.isin(['iron_age', ...])`, so these rows
are SILENTLY invisible to the whole pipeline -- no error, no warning, they just
never appear. Found 2026-08-02 when the Athens type build came back with 5 of
the 7 SOS amphorae and `bapd_9018333` (the sixth, accessioned 2026-07-31) was
missing.

Affected (all greek / attica_athens / amphora):
    bapd_9018333   shape_specific sos, -625/-575   -- PROFILED, was being dropped
    bapd_9030353   belly_type_b,  undated          -- not yet profiled
    bapd_9030589   bail,          undated          -- not yet profiled

Only the first is profiled, so only it affected a build; the other two would
have gone missing the moment they were.

Dry run by default; pass --apply to write. Writes a timestamped backup first.
"""
import argparse
import shutil
import time

import pandas as pd

MD = '/Users/armandleroi/Documents/Global-Pot-Project/main_data/master_metadata.csv'
BAD, GOOD = 'iron-age', 'iron_age'

ap = argparse.ArgumentParser()
ap.add_argument('--apply', action='store_true')
args = ap.parse_args()

m = pd.read_csv(MD, keep_default_na=False, low_memory=False)
hit = m.period_general == BAD
print(f'{int(hit.sum())} row(s) with period_general == {BAD!r}')
print(m.loc[hit, ['gpp_no', 'culture_specific', 'region_made_found',
                  'shape_general', 'shape_specific', 'date_earliest',
                  'date_latest', 'period_general']].to_string(index=False))

if not hit.any():
    print('nothing to do')
elif not args.apply:
    print(f'\nDRY RUN -- would set period_general = {GOOD!r} on the above. '
          'Re-run with --apply to write.')
else:
    bak = MD.replace('.csv', f'.bak_{time.strftime("%Y%m%d_%H%M%S")}.csv')
    shutil.copy2(MD, bak)
    m.loc[hit, 'period_general'] = GOOD
    m.to_csv(MD, index=False)
    chk = pd.read_csv(MD, keep_default_na=False, low_memory=False)
    assert (chk.period_general == BAD).sum() == 0
    assert len(chk) == len(m)
    print(f'\nbackup {bak}')
    print(f'wrote {MD}: {int(hit.sum())} row(s) -> {GOOD!r}; '
          f'{len(chk)} rows total, 0 remaining')
