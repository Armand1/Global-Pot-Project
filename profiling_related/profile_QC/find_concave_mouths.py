#!/usr/bin/env python3
"""Flag profiles whose mouth is concave at the centre.

Convention (from start-point fix): point_order=0 is the top-centre of the
symmetrized profile, i.e. (x ≈ 0, y = top). For a vessel with a flat or
convex-up mouth, no point should sit higher than this centre point. If any
flanking point has y > y(point_order=0) + TOL, the mouth dips at the centre
and the profile is flagged.

Writes:
  - concave_mouth_profiles.csv : gpp_no, y_centre, y_max, delta, x_at_ymax
  - concave_mouth_profiles/    : per-profile PNG plots
"""

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

DEFAULT_PARQUET = Path(
    '/Users/armandleroi/Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com/'
    'My Drive/GPP profiling staging/all_profiles_100526.parquet'
)
QC_ROOT = Path(__file__).resolve().parent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--parquet', type=Path, default=DEFAULT_PARQUET)
    ap.add_argument('--out-dir', type=Path, default=QC_ROOT)
    ap.add_argument('--tol', type=float, default=0.01,
                    help='Min delta = y_max - y_centre to flag (normalised units; pot span = 3)')
    ap.add_argument('--no-plots', action='store_true')
    args = ap.parse_args()

    out_csv = args.out_dir / 'concave_mouth_profiles.csv'
    plot_dir = args.out_dir / 'concave_mouth_profiles'
    plot_dir.mkdir(parents=True, exist_ok=True)

    print(f'Reading {args.parquet}')
    df = pd.read_parquet(args.parquet)
    print(f'  {len(df):,} points, {df["gpp_no"].nunique():,} profiles')

    centre = df.loc[df['point_order'] == 0, ['gpp_no', 'x', 'y']] \
               .rename(columns={'x': 'x_centre', 'y': 'y_centre'}) \
               .set_index('gpp_no')

    idx = df.groupby('gpp_no')['y'].idxmax()
    apex = df.loc[idx, ['gpp_no', 'x', 'y']] \
             .rename(columns={'x': 'x_at_ymax', 'y': 'y_max'}) \
             .set_index('gpp_no')

    summary = centre.join(apex)
    summary['delta'] = summary['y_max'] - summary['y_centre']
    flagged = summary[summary['delta'] > args.tol].copy()
    flagged = flagged.sort_values('delta', ascending=False)

    print(f'Flagged {len(flagged):,} profiles with delta > {args.tol}')

    flagged.reset_index()[
        ['gpp_no', 'y_centre', 'y_max', 'delta', 'x_centre', 'x_at_ymax']
    ].to_csv(out_csv, index=False)
    print(f'Wrote {out_csv}')

    if args.no_plots:
        return

    flagged_set = set(flagged.index)
    print(f'Plotting {len(flagged_set)} profiles to {plot_dir}')
    sub = df[df['gpp_no'].isin(flagged_set)].sort_values(['gpp_no', 'point_order'])
    for gpp_no, g in sub.groupby('gpp_no', sort=False):
        x = g['x'].to_numpy()
        y = g['y'].to_numpy()
        # close the loop
        xc = np.append(x, x[0])
        yc = np.append(y, y[0])

        fig, ax = plt.subplots(figsize=(4, 6))
        ax.plot(xc, yc, '-', lw=0.8, color='black')
        ax.plot(x[0], y[0], 'o', color='tab:blue', label=f'centre (po=0)  y={y[0]:.3f}')
        i_max = int(np.argmax(y))
        ax.plot(x[i_max], y[i_max], 'o', color='tab:red',
                label=f'y_max  y={y[i_max]:.3f}  x={x[i_max]:.3f}')
        ax.axvline(0, color='grey', lw=0.4, ls=':')
        ax.axhline(y[0], color='tab:blue', lw=0.4, ls=':')
        ax.set_aspect('equal')
        d = float(flagged.loc[gpp_no, 'delta'])
        ax.set_title(f'{gpp_no}\ndelta = {d:.4f}', fontsize=9)
        ax.legend(fontsize=7, loc='lower center')
        fig.tight_layout()
        fig.savefig(plot_dir / f'{gpp_no}.png', dpi=110)
        plt.close(fig)

    print('Done')


if __name__ == '__main__':
    main()
