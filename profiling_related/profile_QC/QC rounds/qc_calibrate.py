#!/opt/homebrew/bin/python3.9
"""
qc_calibrate.py — Logistic regression on QC metrics + segmentation metrics.

Reads qc_metrics_all.csv, joins segmentation_status CSVs for mask_coverage
and mask_n_components, then fits logistic regression on six features against
human-curated bad-profile labels. Reports honest train/test AUC, then scores
every pot and writes a review queue sorted by P(bad) descending.

Only pots with segmentation status are used for training (the ~24k oriented
+ retrained set). All pots are scored at the end — those without seg features
get median-imputed values.
"""

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler

HOME = Path.home()
QC_ROOT = (HOME / 'Documents/Global-Pot-Project/profiling_related/profile_QC')
QC_METRICS_PATH = QC_ROOT / 'qc_metrics_all.csv'
QUEUE_PATH = QC_ROOT / 'qc_review_queue.csv'

SEG_STATUS_PATHS = [
    QC_ROOT / 'segmentation_status.csv',
    QC_ROOT / 'segmentation_status_retrained.csv',
]

BAD_ROOT = (HOME / 'Documents/Global-Pot-Project/profiling_related'
            / 'profile_QC/bad_profiles')
BAD_DIRS = [BAD_ROOT / 'identify', BAD_ROOT / 'do not identify']

PROFILE_FEATURES = ['curvature_integral', 'n_width_extrema',
                    'convex_hull_ratio', 'mouth_offset']
SEG_FEATURES = ['mask_coverage', 'mask_n_components']
FEATURES = PROFILE_FEATURES + SEG_FEATURES

MOUTH_OFFSET_THRESHOLD = 0.5


def load_bad_labels(bad_dirs):
    """Walk bad-profile bucket folders. Return dict gpp_no -> bucket name."""
    labels = {}
    for root in bad_dirs:
        if not root.exists():
            print(f'WARNING: {root} not found, skipping')
            continue
        for bucket in sorted(p for p in root.iterdir() if p.is_dir()):
            for f in bucket.iterdir():
                if f.suffix.lower() not in {'.jpg', '.jpeg', '.png'}:
                    continue
                labels[f.stem] = bucket.name
    return labels


def load_seg_status(paths):
    """Load and merge segmentation status CSVs. Retrained takes priority."""
    frames = []
    for p in paths:
        if p.exists():
            frames.append(pd.read_csv(p))
            print(f'  Loaded {len(frames[-1])} rows from {p.name}')
        else:
            print(f'  WARNING: {p} not found')
    if not frames:
        return pd.DataFrame(columns=['gpp_no', 'mask_coverage',
                                     'mask_n_components'])
    combined = pd.concat(frames).drop_duplicates(subset='gpp_no', keep='last')
    return combined[['gpp_no', 'mask_coverage', 'mask_n_components']]


def main():
    parser = argparse.ArgumentParser(
        description='Fit logistic regression on QC + seg metrics, write '
                    'review queue.')
    parser.add_argument('--seed', type=int, default=42,
                        help='train/test split seed')
    parser.add_argument('--test-frac', type=float, default=0.2,
                        help='held-out fraction (stratified)')
    parser.add_argument('--top', type=int, default=20,
                        help='print top-N of the review queue')
    args = parser.parse_args()

    if not QC_METRICS_PATH.exists():
        print(f'ERROR: {QC_METRICS_PATH} not found.')
        sys.exit(1)

    print(f'Reading {QC_METRICS_PATH}')
    df = pd.read_csv(QC_METRICS_PATH)
    df = df.drop_duplicates(subset='gpp_no', keep='last').reset_index(drop=True)
    print(f'Loaded {len(df)} pots.')

    # --- Load segmentation status ---------------------------------------------
    print('Loading segmentation status...')
    seg = load_seg_status(SEG_STATUS_PATHS)
    df = df.merge(seg, on='gpp_no', how='left')
    n_with_seg = df['mask_coverage'].notna().sum()
    print(f'Pots with seg status: {n_with_seg} / {len(df)}')

    # --- Load bad labels ------------------------------------------------------
    bad_labels = load_bad_labels(BAD_DIRS)
    df['bad_class'] = df['gpp_no'].map(bad_labels).fillna('')
    df['is_bad'] = (df['bad_class'] != '').astype(int)

    n_bad_total = int(df['is_bad'].sum())
    n_bad_listed = len(bad_labels)
    print(f'Known-bad gpp_nos in label trees:        {n_bad_listed}')
    print(f'Known-bad gpp_nos matched to qc_metrics: {n_bad_total}')
    if n_bad_listed > n_bad_total:
        missing = set(bad_labels) - set(df['gpp_no'])
        print(f'  ({len(missing)} not yet profiled — will appear after full '
              'reprocess.)')

    if n_bad_total < 20:
        print('ERROR: <20 labelled bads matched, regression not meaningful.')
        sys.exit(1)

    # --- Training set: only pots with seg status ------------------------------
    has_seg = df['mask_coverage'].notna()
    df_train = df[has_seg].copy()
    n_bad_train = int(df_train['is_bad'].sum())
    print(f'\nTraining on {len(df_train)} pots with seg status '
          f'({n_bad_train} bads)')

    # --- Features + impute ----------------------------------------------------
    X_train_raw = df_train[FEATURES].astype(float).values
    y_train = df_train['is_bad'].values

    n_with_nan = int(np.isnan(X_train_raw).any(axis=1).sum())
    if n_with_nan:
        print(f'NaN in training features: {n_with_nan} rows — filling with '
              'column medians.')
    imputer = SimpleImputer(strategy='median')
    X_train = imputer.fit_transform(X_train_raw)

    scaler = StandardScaler().fit(X_train)
    Xs_train = scaler.transform(X_train)

    # --- Honest train/test split + fit ----------------------------------------
    X_tr, X_te, y_tr, y_te = train_test_split(
        Xs_train, y_train,
        test_size=args.test_frac,
        random_state=args.seed,
        stratify=y_train,
    )
    clf = LogisticRegression(max_iter=1000, class_weight='balanced')
    clf.fit(X_tr, y_tr)

    auc_tr = roc_auc_score(y_tr, clf.predict_proba(X_tr)[:, 1])
    auc_te = roc_auc_score(y_te, clf.predict_proba(X_te)[:, 1])
    print()
    print('=== Held-out evaluation ===')
    print(f'  train AUC: {auc_tr:.3f}  ({(y_tr == 1).sum()} pos / '
          f'{len(y_tr)} total)')
    print(f'  test  AUC: {auc_te:.3f}  ({(y_te == 1).sum()} pos / '
          f'{len(y_te)} total)')

    print()
    print('=== Standardized coefficients (sign + magnitude) ===')
    coefs = clf.coef_[0]
    for name, c in zip(FEATURES, coefs):
        print(f'  {name:22s} {c:+.3f}')
    print(f'  intercept              {float(clf.intercept_[0]):+.3f}')

    # --- Refit on all training data, score everything -------------------------
    clf_full = LogisticRegression(max_iter=1000, class_weight='balanced')
    clf_full.fit(Xs_train, y_train)

    X_all_raw = df[FEATURES].astype(float).values
    X_all = imputer.transform(X_all_raw)
    Xs_all = scaler.transform(X_all)
    p_bad = clf_full.predict_proba(Xs_all)[:, 1]

    df_out = df[['gpp_no'] + FEATURES + ['bad_class']].copy()
    df_out.insert(1, 'p_bad', p_bad.round(6))
    df_out['label'] = np.where(df['is_bad'] == 1, 'bad', '')

    # Hard filter: flag profiles whose start point is across the mouth
    if 'mouth_offset' in df.columns:
        bad_mouth = df_out['mouth_offset'].astype(float).abs() > MOUTH_OFFSET_THRESHOLD
        n_bad_mouth = int(bad_mouth.sum())
        df_out['bad_mouth'] = np.where(bad_mouth, True, False)
        print()
        print(f'=== Mouth offset filter (threshold {MOUTH_OFFSET_THRESHOLD}) ===')
        print(f'  Flagged: {n_bad_mouth} pots with |mouth_offset| > '
              f'{MOUTH_OFFSET_THRESHOLD}')

    # Hard filter: segmentation auto_pass failure
    cov = df_out['mask_coverage'].astype(float)
    ncomp = df_out['mask_n_components'].astype(float)
    seg_fail = ((cov < 0.05) | (cov > 0.92) | (ncomp > 3)) & cov.notna()
    n_seg_fail = int(seg_fail.sum())
    df_out['seg_fail'] = np.where(seg_fail, True, False)
    print()
    print(f'=== Segmentation hard filter ===')
    print(f'  Flagged: {n_seg_fail} pots (coverage <0.05 or >0.92, '
          f'or components >3)')

    df_out = df_out.sort_values('p_bad', ascending=False).reset_index(
        drop=True)
    df_out.to_csv(QUEUE_PATH, index=False)
    print()
    print(f'Wrote {QUEUE_PATH}  ({len(df_out)} rows)')

    print()
    print(f'=== Top {args.top} by P(bad) ===')
    print(df_out.head(args.top)[['gpp_no', 'p_bad', 'label', 'bad_class']
                                ].to_string(index=False))


if __name__ == '__main__':
    main()
