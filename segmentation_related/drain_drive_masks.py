#!/usr/bin/env python3
"""
drain_drive_masks.py — Get the Google Drive segmentation folders back under
Google's ~10,000-items-per-folder limit.

The problem (hit 2026-07-30): `masks_retrained/` and `mask_overlays_retrained/`
hold 69,300 files each. Past roughly 10,000, Drive I/O becomes unreliable --
`os.listdir` raises OSError(Errno 5) and writes time out. This broke Cell 3 of
segmentation_2.0.ipynb and stalled a segmentation run mid-flight.

Note the FUSE mount reports these folders as 65,535 entries; that is the mount's
own display cap, not the true count. Only the API listing gives 69,300.

Which folder actually matters: review_masks_SAM_retrained.py globs the OVERLAY
directory to build its index (unless given --sample-file, which looks files up
by name and so sidesteps it). Masks are only ever opened by name. So pruning
overlays is the fix; migrating masks is housekeeping.

It is a Drive-specific limit, not a general one: OneDrive holds 130,738 files
in a single flat `images/originals/` folder without complaint. So the fix is to
drain the Drive folders back to what ARCHITECTURE.md already says they should
be -- transient staging -- rather than to shard them.

    prune-overlays   Delete overlays for pots already reviewed. Overlays are
                     pure derivatives (Cell 6 regenerates one in milliseconds
                     from mask + original), so this is free. Overlays for
                     pots NOT yet reviewed are kept: the review viewer needs
                     them.

    migrate-masks    Copy masks Drive -> OneDrive images/derived/segmented/,
                     verify every one, and only then delete from Drive.

Everything runs through rclone, which uses the Drive and Graph APIs directly
and pages large listings correctly. Do NOT do this through the FUSE mounts:
enumeration is precisely what is broken there, and per-file reads run about
1.3 s, which is ~24 hours for 65k files.

Both subcommands are DRY RUN unless given --apply, and migrate-masks refuses to
delete anything it has not first verified present at the destination.

Prerequisite: a working `gdrive:` remote. Google refresh tokens do not lapse
with inactivity, so this one generally keeps working; it is the `onedrive:`
remote whose Microsoft *business* refresh token dies after ~90 days idle.
Either way, `rclone config reconnect <remote>:` is the fix.

Usage:
    python3 segmentation_related/drain_drive_masks.py inventory
    python3 segmentation_related/drain_drive_masks.py prune-overlays
    python3 segmentation_related/drain_drive_masks.py prune-overlays --apply
    python3 segmentation_related/drain_drive_masks.py migrate-masks
    python3 segmentation_related/drain_drive_masks.py migrate-masks --apply
"""

import argparse
import csv
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
MANIFEST = REPO_ROOT / "main_data" / "originals_manifest.csv"

GD_BASE = "gdrive:GPP profiling staging/segmentation_output"
GD_MASKS = f"{GD_BASE}/masks_retrained"
GD_OVERLAYS = f"{GD_BASE}/mask_overlays_retrained"
OD_SEGMENTED = "onedrive:Global Pot Project  Master/images/derived/segmented"

DRIVE_ITEM_LIMIT = 10_000


def rclone(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    r = subprocess.run(["rclone", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        msg = r.stderr.strip()
        if "invalid_grant" in msg or "token" in msg.lower():
            sys.exit(f"rclone failed -- the remote's token has probably expired:\n"
                     f"{msg}\n\nFix with:  rclone config reconnect gdrive:")
        sys.exit(f"rclone {' '.join(args[:2])} failed:\n{msg}")
    return r


def listing(remote: str) -> set[str]:
    """Filenames in a remote folder, via the API rather than the FUSE mount.

    Slow on the oversized folders -- Drive pages ~1000 entries per request, so
    65k files is minutes, not seconds. Announced before it starts, and flushed,
    because stdout is block-buffered when piped and the caller would otherwise
    watch a silent terminal for ten minutes.
    """
    print(f"  listing {remote.split('/')[-1]} ...", end=" ", flush=True)
    out = rclone("lsf", remote, "--files-only").stdout
    names = {ln.strip() for ln in out.splitlines() if ln.strip()}
    print(f"{len(names):,} files", flush=True)
    return names


def reviewed_pots() -> set[str]:
    """Pots whose mask has already been through review.

    A non-empty mask_status is the record that a human looked at it. Those
    overlays have served their purpose; pots still blank are awaiting review
    and their overlays must be kept.
    """
    with open(MANIFEST, newline="", encoding="utf-8") as f:
        return {r["gpp_no"] for r in csv.DictReader(f)
                if r.get("gpp_no") and (r.get("mask_status") or "").strip()}


def report(label: str, n: int, drive: bool = True) -> None:
    """Print a count, flagging it only where the limit actually applies.

    The ~10k ceiling is Google Drive's alone. OneDrive carries 130,738 files in
    a single flat images/originals/ folder without complaint, so flagging its
    folders would invent a problem that does not exist.
    """
    flag = ""
    if drive and n > DRIVE_ITEM_LIMIT:
        flag = f"  <-- over Drive's {DRIVE_ITEM_LIMIT:,} limit"
    print(f"  {label:38s} {n:>8,}{flag}")


def batch_file(names) -> str:
    tmp = tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False)
    tmp.write("\n".join(sorted(names)))
    tmp.close()
    return tmp.name


# ── Subcommands ──────────────────────────────────────────────────────────────

def cmd_inventory(_args) -> None:
    print("Drive segmentation_output (via API, not the mount):")
    masks, overlays = listing(GD_MASKS), listing(GD_OVERLAYS)
    report("masks_retrained/", len(masks))
    report("mask_overlays_retrained/", len(overlays))
    print("\nOneDrive:")
    report("images/derived/segmented/", len(listing(OD_SEGMENTED)), drive=False)

    done = reviewed_pots()
    prunable = {f for f in overlays if Path(f).stem in done}
    print(f"\nOverlays belonging to already-reviewed pots: {len(prunable):,}")
    print(f"Overlays that must be kept for pending review: {len(overlays) - len(prunable):,}")


def cmd_prune_overlays(args) -> None:
    overlays = listing(GD_OVERLAYS)
    done = reviewed_pots()
    prunable = {f for f in overlays if Path(f).stem in done}
    keep = len(overlays) - len(prunable)

    print(f"Overlays on Drive:        {len(overlays):,}")
    print(f"  reviewed -> deletable:  {len(prunable):,}")
    print(f"  pending  -> keep:       {keep:,}")
    report("after pruning", keep)

    if not prunable:
        print("\nNothing to prune.")
        return
    if not args.apply:
        print("\nDry run. Re-run with --apply to delete.")
        return

    # Safe to delete outright: an overlay is regenerated from mask + original
    # by Cell 6, so nothing unrecoverable is destroyed.
    path = batch_file(prunable)
    print(f"\nDeleting {len(prunable):,} overlays...")
    rclone("delete", GD_OVERLAYS, "--files-from", path, "--transfers", "16", "-P")
    report("mask_overlays_retrained/ now", len(listing(GD_OVERLAYS)))
    print("\nRemember: trashed files still count toward the folder total. "
          "Empty Drive Trash.")


def cmd_migrate_masks(args) -> None:
    src, dst = listing(GD_MASKS), listing(OD_SEGMENTED)
    print(f"masks_retrained/ on Drive:            {len(src):,}")
    print(f"images/derived/segmented/ on OneDrive:{len(dst):,}")

    collisions = src & dst
    fresh = src - dst
    print(f"  already at destination (same name):  {len(collisions):,}")
    print(f"  to copy:                             {len(fresh):,}")

    if collisions and not args.overwrite:
        print(f"\n{len(collisions):,} names exist in both places. These are most "
              "likely an older mask of the same pot, which the retrained mask "
              "should supersede -- but this script will not decide that for you. "
              "Re-run with --overwrite to replace them, or they are skipped.")

    if not args.apply:
        print("\nDry run. Re-run with --apply to copy (nothing is deleted in "
              "this step either way).")
        return

    to_copy = src if args.overwrite else fresh
    if to_copy:
        path = batch_file(to_copy)
        print(f"\nCopying {len(to_copy):,} masks to OneDrive...")
        rclone("copy", GD_MASKS, OD_SEGMENTED, "--files-from", path,
               "--transfers", "16", "--checkers", "32", "-P")

    # Verify before destroying. One-way: every Drive file must exist and match
    # at the destination; extra files already on OneDrive are not a problem.
    print("\nVerifying with rclone check --one-way ...")
    chk = rclone("check", GD_MASKS, OD_SEGMENTED, "--one-way", check=False)
    if chk.returncode != 0:
        print(chk.stderr.strip()[-2000:])
        sys.exit("\nVerification FAILED. Nothing deleted from Drive. "
                 "Resolve the differences and re-run.")
    print("Verified: every Drive mask is present and identical on OneDrive.")

    if not args.delete_source:
        print("\nCopy verified. Drive copies left in place.\n"
              "Re-run with --apply --delete-source to remove them "
              "(this is the step that actually frees the folder).")
        return

    print(f"\nDeleting {len(src):,} masks from Drive...")
    rclone("delete", GD_MASKS, "--transfers", "16", "-P")
    report("masks_retrained/ now", len(listing(GD_MASKS)))
    print("\nRemember: trashed files still count toward the folder total. "
          "Empty Drive Trash.")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("inventory", help="Count everything. Changes nothing.")

    p = sub.add_parser("prune-overlays", help="Delete overlays of reviewed pots.")
    p.add_argument("--apply", action="store_true")

    p = sub.add_parser("migrate-masks", help="Copy masks to OneDrive, verify, "
                                             "then optionally delete from Drive.")
    p.add_argument("--apply", action="store_true")
    p.add_argument("--overwrite", action="store_true",
                   help="Replace same-named masks already on OneDrive.")
    p.add_argument("--delete-source", action="store_true",
                   help="After verification passes, delete the Drive copies.")

    args = ap.parse_args()
    {"inventory": cmd_inventory,
     "prune-overlays": cmd_prune_overlays,
     "migrate-masks": cmd_migrate_masks}[args.cmd](args)


if __name__ == "__main__":
    main()
