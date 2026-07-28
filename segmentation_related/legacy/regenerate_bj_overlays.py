"""Regenerate missing bj_ overlays from saved masks + OneDrive originals.

Reproduces the overlay-rendering step from segmentation_2.0.ipynb Cell 5/6
for the bj_ collection, which has masks on Drive but zero overlays.
"""

import csv
import os
import sys
from pathlib import Path

import numpy as np
from PIL import Image
from skimage import measure as sk_measure

ORIGINALS_DIR = Path(
    "/Users/armandleroi/Library/CloudStorage/OneDrive-ImperialCollegeLondon/"
    "Global Pot Project  Master/images/originals"
)
SEG_DIR = Path(
    "/Users/armandleroi/Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com/"
    "My Drive/GPP profiling staging/segmentation_output"
)
MASKS_DIR = SEG_DIR / "masks"
OVERLAYS_DIR = SEG_DIR / "mask_overlays"
STATUS_CSV = SEG_DIR / "segmentation_status.csv"

PREFIX = "bj_"


def load_status_pass_map() -> dict[str, bool]:
    out: dict[str, bool] = {}
    with open(STATUS_CSV) as f:
        for row in csv.DictReader(f):
            if row["gpp_no"].startswith(PREFIX):
                out[row["gpp_no"]] = row["auto_pass"] == "True"
    return out


def compute_auto_pass(mask: np.ndarray) -> bool:
    coverage = float(mask.sum()) / float(mask.size)
    n_comp = int(sk_measure.label(mask.astype(np.uint8)).max())
    return (0.05 <= coverage <= 0.92) and (n_comp <= 3)


def render_overlay(img_np: np.ndarray, mask: np.ndarray, auto_pass: bool) -> np.ndarray:
    ov = img_np.copy().astype(np.float32)
    if auto_pass:
        ov[mask, 0] *= 0.6
        ov[mask, 1] = np.clip(ov[mask, 1] * 0.6 + 255 * 0.4, 0, 255)
        ov[mask, 2] *= 0.6
    else:
        ov[mask, 0] = np.clip(ov[mask, 0] * 0.5 + 255 * 0.5, 0, 255)
        ov[mask, 1] *= 0.5
        ov[mask, 2] *= 0.5
    return ov.astype(np.uint8)


def main() -> None:
    pass_map = load_status_pass_map()
    print(f"Status rows for {PREFIX}: {len(pass_map)}")

    mask_files = sorted(p for p in MASKS_DIR.iterdir() if p.name.startswith(PREFIX) and p.suffix == ".png")
    print(f"Mask files for {PREFIX}: {len(mask_files)}")

    todo = [p for p in mask_files if not (OVERLAYS_DIR / f"{p.stem}.jpg").exists()]
    print(f"Overlays to generate: {len(todo)}")

    written = skipped_no_orig = errors = 0
    for i, mask_path in enumerate(todo, 1):
        gpp_no = mask_path.stem
        orig_path = ORIGINALS_DIR / f"{gpp_no}.jpg"
        if not orig_path.exists():
            skipped_no_orig += 1
            continue
        try:
            img_np = np.array(Image.open(orig_path).convert("RGB"))
            mask_png = np.array(Image.open(mask_path).convert("L"))
            mask = mask_png < 128

            if img_np.shape[:2] != mask.shape:
                mask = np.array(
                    Image.fromarray(mask.astype(np.uint8) * 255).resize(
                        (img_np.shape[1], img_np.shape[0]), Image.NEAREST
                    )
                ) > 127

            auto_pass = pass_map.get(gpp_no)
            if auto_pass is None:
                auto_pass = compute_auto_pass(mask)

            overlay = render_overlay(img_np, mask, auto_pass)
            Image.fromarray(overlay).save(OVERLAYS_DIR / f"{gpp_no}.jpg", quality=90)
            written += 1
        except Exception as e:
            errors += 1
            print(f"  ERROR {gpp_no}: {e}", file=sys.stderr)

        if i % 200 == 0:
            print(f"  [{i}/{len(todo)}] written={written} skipped={skipped_no_orig} errors={errors}")

    print(f"\nDone. written={written} missing_original={skipped_no_orig} errors={errors}")


if __name__ == "__main__":
    main()
