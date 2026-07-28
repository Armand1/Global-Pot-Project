#!/usr/bin/env python3
"""Flag profiles whose left and right halves do not match.

Profiles are nominally symmetrized about x=0, but some appear visibly
asymmetric. To quantify: reflect the profile across x=0 (i.e. (x,y) -> (-x,y))
and measure how far the reflected curve sits from the original. The asymmetry
index is the symmetric mean nearest-neighbour distance between the two point
sets (chamfer distance):

    A = 0.5 * ( mean_i min_j d(p_i, q_j)  +  mean_j min_i d(p_i, q_j) )

where p = original points and q = reflected points. A = 0 for a perfectly
symmetric profile. Units are the same as the (x,y) coordinates (pot span = 3).

Writes:
  - asymmetric_profiles.csv : gpp_no, asymmetry, n_points
  - asymmetric_profiles/    : per-profile PNG overlays (original + reflected)
"""

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

DEFAULT_PARQUET = Path(
    '/Users/armandleroi/Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com/'
    'My Drive/GPP profiling staging/all_profiles_100526.parquet'
)
QC_ROOT = Path(__file__).resolve().parent


def chamfer(p: np.ndarray, q: np.ndarray) -> float:
    tp = cKDTree(p)
    tq = cKDTree(q)
    d_pq, _ = tq.query(p, k=1)
    d_qp, _ = tp.query(q, k=1)
    return 0.5 * (d_pq.mean() + d_qp.mean())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--parquet', type=Path, default=DEFAULT_PARQUET)
    ap.add_argument('--out-dir', type=Path, default=QC_ROOT)
    ap.add_argument('--threshold', type=float, default=0.02,
                    help='Min asymmetry to flag (coord units; pot span = 3)')
    ap.add_argument('--no-plots', action='store_true')
    ap.add_argument('--max-plots', type=int, default=None,
                    help='Plot only the top-N worst (optional)')
    args = ap.parse_args()

    out_csv = args.out_dir / 'asymmetric_profiles.csv'
    plot_dir = args.out_dir / 'asymmetric_profiles'
    plot_dir.mkdir(parents=True, exist_ok=True)

    print(f'Reading {args.parquet}')
    df = pd.read_parquet(args.parquet)
    df = df.sort_values(['gpp_no', 'point_order'])
    print(f'  {len(df):,} points, {df["gpp_no"].nunique():,} profiles')

    rows = []
    for gpp_no, g in df.groupby('gpp_no', sort=False):
        xy = g[['x', 'y']].to_numpy()
        ref = xy.copy()
        ref[:, 0] = -ref[:, 0]
        a = chamfer(xy, ref)
        rows.append((gpp_no, a, len(xy)))

    res = pd.DataFrame(rows, columns=['gpp_no', 'asymmetry', 'n_points'])
    res = res.sort_values('asymmetry', ascending=False).reset_index(drop=True)
    res.to_csv(out_csv, index=False)
    print(f'Wrote {out_csv}  ({len(res):,} rows)')

    flagged = res[res['asymmetry'] > args.threshold]
    print(f'Flagged {len(flagged):,} profiles with asymmetry > {args.threshold}')
    print('Top 10:')
    print(flagged.head(10).to_string(index=False))

    if args.no_plots:
        return

    to_plot = flagged
    if args.max_plots is not None:
        to_plot = to_plot.head(args.max_plots)

    print(f'Plotting {len(to_plot)} profiles to {plot_dir}')
    flagged_set = set(to_plot['gpp_no'])
    sub = df[df['gpp_no'].isin(flagged_set)]
    a_lookup = dict(zip(to_plot['gpp_no'], to_plot['asymmetry']))

    for gpp_no, g in sub.groupby('gpp_no', sort=False):
        x = g['x'].to_numpy()
        y = g['y'].to_numpy()
        xc = np.append(x, x[0])
        yc = np.append(y, y[0])

        fig, ax = plt.subplots(figsize=(4, 6))
        ax.plot(xc, yc, '-', lw=0.8, color='black', label='profile')
        ax.plot(-xc, yc, '-', lw=0.8, color='tab:red', alpha=0.6, label='reflected')
        ax.axvline(0, color='grey', lw=0.4, ls=':')
        ax.set_aspect('equal')
        ax.set_title(f'{gpp_no}\nasymmetry = {a_lookup[gpp_no]:.4f}', fontsize=9)
        ax.legend(fontsize=7, loc='lower center')
        fig.tight_layout()
        fig.savefig(plot_dir / f'{gpp_no}.png', dpi=110)
        plt.close(fig)

    print('Done')


if __name__ == '__main__':
    main()
