#!/usr/bin/env python3
"""
train_quality_classifier.py — Train a DINOv2-based image quality classifier
and score all unlabeled pot images.

Steps:
  1. Build training set from selections.json (multiples) and rejections.json (singletons)
  2. Embed all training images with DINOv2 (cached to data/clip_cache/)
  3. Train logistic regression: good vs bad
  4. Embed all unlabeled images in not_in_manifest_multiples/
  5. Per unlabeled pot: pick highest-scoring image
  6. Write ranked_candidates.csv — sorted best-first, ready for review_selected.py

Usage:
    python scripts/train_quality_classifier.py            # full run
    python scripts/train_quality_classifier.py --no-embed # skip embedding, use cache
    python scripts/train_quality_classifier.py --score-only # load saved model, just score
"""

import argparse
import json
import os
import re
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
import torch
from PIL import Image
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import cross_val_score
from sklearn.preprocessing import normalize
from transformers import AutoImageProcessor, AutoModel

# ── Paths ─────────────────────────────────────────────────────────────────────

ARCHIVE_BASE = Path('/Volumes/ARCHIVE 3/pots/Greek Vases images/original images/images for study')
MULTI_DIR    = ARCHIVE_BASE / 'not_in_manifest_multiples'
SINGLE_DIR   = ARCHIVE_BASE / 'for_intake'
CACHE_DIR    = Path(__file__).resolve().parent.parent / 'data' / 'dino_cache'
MODEL_FILE   = CACHE_DIR / 'classifier.npz'
OUTPUT_CSV   = ARCHIVE_BASE / 'ranked_candidates.csv'

CACHE_DIR.mkdir(parents=True, exist_ok=True)

EXTS = {'.jpg', '.jpeg', '.png', '.tif', '.tiff'}

# ── DINOv2 setup ──────────────────────────────────────────────────────────────

def load_dino():
    print('Loading DINOv2 (facebook/dinov2-base)...', flush=True)
    processor = AutoImageProcessor.from_pretrained('facebook/dinov2-base')
    model     = AutoModel.from_pretrained('facebook/dinov2-base')

    if torch.backends.mps.is_available():
        device = 'mps'
        os.environ.setdefault('PYTORCH_ENABLE_MPS_FALLBACK', '1')
    elif torch.cuda.is_available():
        device = 'cuda'
    else:
        device = 'cpu'

    model = model.to(device).eval()
    print(f'  Device: {device}')
    return model, processor, device


def embed_images(paths: list, model, processor, device, cache_file: Path, batch_size=32) -> tuple:
    """Embed images, using/updating cache. Returns (embeddings, valid_paths)."""
    cached = np.load(cache_file, allow_pickle=True).item() if cache_file.exists() else {}

    missing = [(i, p) for i, p in enumerate(paths) if str(p) not in cached]

    if missing:
        print(f'  Embedding {len(missing)} images ({len(cached)} cached)...', flush=True)
        for batch_start in range(0, len(missing), batch_size):
            batch = missing[batch_start:batch_start + batch_size]
            imgs, valid = [], []
            for i, p in batch:
                try:
                    imgs.append(Image.open(p).convert('RGB'))
                    valid.append((i, p))
                except Exception as e:
                    print(f'  WARN: {p.name}: {e}')

            if not imgs:
                continue

            inputs = processor(images=imgs, return_tensors='pt').to(device)
            with torch.no_grad():
                outputs = model(**inputs)
            feats = outputs.last_hidden_state[:, 0, :].float().cpu().numpy()  # CLS token
            feats = normalize(feats)

            for j, (_, p) in enumerate(valid):
                cached[str(p)] = feats[j]

            done = min(batch_start + batch_size, len(missing))
            print(f'  {done}/{len(missing)}', end='\r', flush=True)

        print()
        np.save(cache_file, cached)
        print(f'  Cache saved: {cache_file}')

    result, valid_paths = [], []
    for p in paths:
        v = cached.get(str(p))
        if v is not None:
            result.append(v)
            valid_paths.append(p)

    return np.array(result), valid_paths


# ── Training set ──────────────────────────────────────────────────────────────

def build_training_set():
    pat_multi = re.compile(r'pot_number(\d+)\.0_', re.IGNORECASE)
    pat_bapd  = re.compile(r'bapd_(\d+)', re.IGNORECASE)
    good_paths, bad_paths = [], []

    # Multiples: selected = good, unchosen + none = bad
    sel_file = MULTI_DIR / 'selections.json'
    if sel_file.exists():
        with open(sel_file) as f:
            selections = json.load(f)
        pot_files = defaultdict(list)
        for f in MULTI_DIR.iterdir():
            if f.is_file() and f.suffix.lower() in EXTS:
                m = pat_multi.search(f.name)
                if m:
                    pot_files[m.group(1)].append(f)
        for pot_num, choice in selections.items():
            files = pot_files.get(pot_num, [])
            if choice and choice != 'none':
                chosen = MULTI_DIR / choice
                if chosen.exists():
                    good_paths.append(chosen)
                bad_paths.extend(f for f in files if f.name != choice)
            elif choice == 'none':
                bad_paths.extend(files)

    # Singletons: kept = good, rejected = bad
    rej_file = SINGLE_DIR / 'rejections.json'
    if rej_file.exists():
        with open(rej_file) as f:
            rejections = {k: v for k, v in json.load(f).items() if k != '__progress__'}
        for f in SINGLE_DIR.iterdir():
            if not f.is_file() or f.suffix.lower() not in EXTS:
                continue
            m = pat_multi.search(f.name) or pat_bapd.search(f.name)
            if not m:
                continue
            if rejections.get(m.group(1)):
                bad_paths.append(f)
            else:
                good_paths.append(f)

    print(f'Training set: {len(good_paths)} good, {len(bad_paths)} bad')
    return good_paths, bad_paths


def get_labeled_pots():
    sel_file = MULTI_DIR / 'selections.json'
    if sel_file.exists():
        with open(sel_file) as f:
            return set(json.load(f).keys())
    return set()


# ── Unlabeled images ──────────────────────────────────────────────────────────

def build_unlabeled_set(labeled_pots: set):
    pat = re.compile(r'pot_number(\d+)\.0_', re.IGNORECASE)
    pot_files = defaultdict(list)
    for f in MULTI_DIR.iterdir():
        if f.is_file() and f.suffix.lower() in EXTS:
            m = pat.search(f.name)
            if m and m.group(1) not in labeled_pots:
                pot_files[m.group(1)].append(f)
    total_imgs = sum(len(v) for v in pot_files.values())
    print(f'Unlabeled pots: {len(pot_files)}, images: {total_imgs}')
    return pot_files


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--no-embed',   action='store_true')
    parser.add_argument('--score-only', action='store_true')
    args = parser.parse_args()

    model, processor, device = load_dino()

    good_paths, bad_paths = build_training_set()
    labeled_pots = get_labeled_pots()

    if not args.score_only:
        print('\nEmbedding training images...')
        good_emb, _ = embed_images(good_paths, model, processor, device,
                                   CACHE_DIR / 'embeddings_good.npy')
        bad_emb,  _ = embed_images(bad_paths,  model, processor, device,
                                   CACHE_DIR / 'embeddings_bad.npy')

        X = np.vstack([good_emb, bad_emb])
        y = np.array([1] * len(good_emb) + [0] * len(bad_emb))

        print(f'\nTraining classifier on {len(X)} examples...')
        clf = LogisticRegression(max_iter=1000, class_weight='balanced', C=1.0)
        scores = cross_val_score(clf, X, y, cv=5, scoring='roc_auc')
        print(f'Cross-val AUC: {scores.mean():.3f} ± {scores.std():.3f}')
        clf.fit(X, y)

        np.savez(MODEL_FILE, coef=clf.coef_, intercept=clf.intercept_)
        print(f'Model saved: {MODEL_FILE}')
    else:
        if not MODEL_FILE.exists():
            print('No saved model found.'); sys.exit(1)
        data = np.load(MODEL_FILE)
        clf = LogisticRegression()
        clf.coef_      = data['coef']
        clf.intercept_ = data['intercept']
        clf.classes_   = np.array([0, 1])

    print('\nBuilding unlabeled set...')
    pot_files = build_unlabeled_set(labeled_pots)
    all_unlabeled = [f for files in pot_files.values() for f in files]

    print('Embedding unlabeled images...')
    unlab_emb, unlab_valid = embed_images(all_unlabeled, model, processor, device,
                                          CACHE_DIR / 'embeddings_unlabeled.npy')

    probs = clf.predict_proba(unlab_emb)[:, 1]
    path_to_score = {str(p): s for p, s in zip(unlab_valid, probs)}

    # Per pot: pick highest-scoring image
    pat = re.compile(r'pot_number(\d+)\.0_', re.IGNORECASE)
    best_per_pot = {}
    for pot_num, files in pot_files.items():
        scored = [(path_to_score.get(str(f), 0.0), f) for f in files]
        best_score, best_file = max(scored)
        best_per_pot[pot_num] = (best_score, best_file, len(files))

    ranked = sorted(best_per_pot.items(), key=lambda x: x[1][0], reverse=True)

    with open(OUTPUT_CSV, 'w') as out:
        out.write('pot_num,score,n_images,best_file\n')
        for pot_num, (score, best_file, n) in ranked:
            out.write(f'{pot_num},{score:.4f},{n},{best_file.name}\n')

    print(f'\nRanked candidates: {OUTPUT_CSV}')
    print(f'Unlabeled pots scored: {len(ranked)}')
    print(f'\nTop 10:')
    for pot_num, (score, best_file, n) in ranked[:10]:
        print(f'  bapd_{pot_num}  score={score:.3f}  n={n}')
    print(f'\nBottom 10:')
    for pot_num, (score, best_file, n) in ranked[-10:]:
        print(f'  bapd_{pot_num}  score={score:.3f}  n={n}')


if __name__ == '__main__':
    main()
