# NOTES TOWARDS A FULL GPP AUDIT

Working notes, 2026-07-27. Findings from a partial look triggered by the amphora
profile-QC cleanup. **The systematic audit happens tomorrow.** This file records what
we already know so we don't re-derive it. Nothing here is committed; nothing on GDrive
was changed.

---

## 0. What kicked this off

While removing 82 bad-profile amphora pots from the upstream GPP, two things looked
wrong: (a) 4 of them had no contour in `main_data/gpp_master_profiles.parquet` despite
`profile_present==1`, and (b) the parquet held only ~31k pots when we expected ~100k.
Both turned out to be symptoms of the same thing — **the local parquet is stale** — and
pulling that thread exposed broader drift accumulated while GPP was untouched (~since
mid-May).

---

## 1. Headline finding: `main_data/gpp_master_profiles.parquet` is NOT the source of truth

It is a **stale snapshot of 31,772 pots** (7,943,000 point-rows), frozen before the big
collections were profiled. It is mostly legacy collections and holds **zero** contours
for nmk, tp, bj, rj, ba, nmj. Do not trust it as the profile store despite its name and
its `main_data/` location.

**The real profile data lives on Google Drive:** `~/Library/CloudStorage/GoogleDrive-armand.leroi@gmail.com/My Drive/GPP profiling staging/`

| artifact | count | notes |
|---|---|---|
| `profiles_oriented/` | 58,793 per-pot CSVs | newer oriented pipeline. nmk 46,920, rj 4,656, tp 2,497, bapd 2,267, nmj 617, bj 560, … `<gpp_no>_symmetrizedprofile.csv` |
| `profiles_clean/` | 54,919 per-pot CSVs | older pipeline. bapd 20,094, tp 8,887, bj 5,404, va 5,106, amph 4,664, met 4,612, … |
| `all_profiles_120526.parquet` | 378 MB (12 May) | latest consolidated build. **CLOUD STUB — only ~8 MB downloaded locally, won't open (`OSError: Couldn't deserialize thrift`) until fully synced** |
| `paraqets_old/all_profiles_{070526,100526}.parquet` | — | earlier dated builds |
| also present | — | `profiles_clean/`, `profile_composites_oriented/`, `profile_composites_clean/`, `segmentation_output/`, `paraqets_old/` |

---

## 2. The counts (as found today)

| source | count |
|---|---|
| `master_metadata.csv` rows / unique gpp_no | 131,688 / **131,686** |
| `originals_manifest.csv` rows / unique gpp_no | 131,563 / **131,563** |
| manifest `profile_present==1` | **107,395** ← the "~100k" is real and correct |
| manifest `profile_present==0` | 24,168 |
| local parquet unique pots | **31,772** (stale) |

manifest `mask_status` breakdown:

| status | count |
|---|---|
| keep | 76,994 |
| no_mask (legacy) | 31,456 |
| exclude | 14,336 |
| *(blank)* | 6,779 |
| bad_pot | 1,732 |
| fix_pot | 259 |
| reject_mask | 7 |

For contrast, ARCHITECTURE.md's last update (2026-05-07) recorded keep=24,029 and
profile_present=1 = 55,797. The corpus has roughly **doubled** since then; the local
parquet did not keep pace.

---

## 3. The core discrepancy (local parquet vs manifest)

- `profile_present==1` in manifest: 107,395
  - of those, in local parquet: **30,841**
  - of those, **MISSING from local parquet: 76,554**
- in local parquet but `profile_present!=1`: **931**

The 76,554 "missing" are entire newer collections the stale parquet predates:

| collection | flagged profiled | in local parquet | missing |
|---|---|---|---|
| nmk (Korea) | 43,723 | 0 | 43,723 |
| tp (Taipei) | 10,940 | 0 | 10,940 |
| bapd | 21,256 | 13,845 | 7,411 |
| bj (Beijing) | 5,786 | 0 | 5,786 |
| rj (Rijksmuseum) | 4,260 | 0 | 4,260 |
| bm | 2,233 | 1,133 | 1,100 |
| met | 4,596 | 3,610 | 986 |
| va | 5,078 | 4,410 | 668 |
| nmj | 579 | 0 | 579 |
| louvre | 2,126 | 1,610 | 516 |
| m (modern) | 950 | 557 | 393 |
| ba | 183 | 0 | 183 |
| amph | 4,578 | 4,570 | 8 |
| mp | 294 | 293 | 1 |
| af | 813 | 813 | 0 |

The "4 mysteriously missing" amphora/bapd/ba pots from the QC step are simply 4 of these
76,554. Non-event.

---

## 4. The drift (why nothing lines up) — the real audit targets

1. **Repo reorganized, uncommitted.** The whole `data/ scripts/ docs/` → `main_data/ …`
   migration per ARCHITECTURE.md sits unstaged in git. This is why we did NOT commit the
   amphora QC edits today. `git status`: old-layout tracked files show as deleted;
   new-layout dirs (`main_data/`, `profiling_related/`, `metadata_related/`, …) are all
   untracked. `ARCHITECTURE.md` itself modified. Three stale worktrees under
   `.claude/worktrees/` each carry an old `data/gpp_master_profiles.parquet` (72 MB).
2. **Build script broken.** `profiling_related/build_all_profiles_parquet.py` reads
   `LEGACY_DIR = …/retruncated_profiles_startfix`, which **no longer exists** on GDrive
   (replaced by `profiles_clean/`). It cannot rebuild the consolidated parquet as
   written. `OUTPUT_PATH` is `all_profiles.parquet` (undated) but only dated files exist
   on disk.
3. **No canonical `all_profiles.parquet`.** Only dated ones (070526 / 100526 / 120526);
   newest is the cloud stub.
4. **master ↔ manifest mismatch.** 131,686 unique in master vs 131,563 in manifest →
   **123 pots in master not in manifest** (not yet chased). Plus the 931 in-parquet but
   `profile_present!=1`.
5. **Is `profile_present` itself accurate?** NOT yet verified. The right check (started,
   then deferred to the systematic pass): diff the manifest `profile_present==1` set
   against the ground-truth set of gpp_nos that actually have a file in
   `profiles_oriented/` ∪ `profiles_clean/`. Over-claim = flagged but no file;
   under-claim = file exists but flagged 0.

---

## 5. State of today's amphora QC edits (so we don't lose track)

Applied to `main_data/originals_manifest.csv` (on disk, **uncommitted**):
- 25 bad pots (vessel genuinely bad) → `mask_status = bad_pot`
- 57 bad profiles (pot fine, extraction chopped lip/base) → `mask_status = ''` (cleared for re-segmentation)
- all 82 → `profile_present = 0`

Also: removed 78 of these from the **stale local parquet** and archived them to
`profiling_related/profile_QC/bad_profiles/amphora_qc_bad_profiles_20260727.parquet`.
**Caveat:** because the local parquet is not the real store, this removal has NOT
propagated — the actual profile files for these 82 pots still sit in `profiles_oriented/`
/ `profiles_clean/` and inside the consolidated GDrive parquet, untouched. The manifest
flag is the meaningful signal; file-level removal from the true store is an open item.

**Backups (timestamped, `main_data/backup metadata/`):**
- `originals_manifest.20260727_155626.pre_amphora_qc.csv`
- `gpp_master_profiles.20260727_155626.pre_amphora_qc.parquet`

The source lists for the 82 are the sorted-by-eye folders under
`…/05_2026_amphora_297_types/type_images/bad/original images/{bad pots, bad profiles}/`.

---

## 6. Proposed audit plan for tomorrow (systematic)

Suggested order — do the profile-store reconciliation first (the thing that triggered
this):

1. **Profile store.** Force-sync `all_profiles_120526.parquet` (or rebuild), confirm its
   true unique-pot count, and pick ONE canonical profile artifact. Fix
   `build_all_profiles_parquet.py`'s dead `retruncated_profiles_startfix` path
   (→ `profiles_clean/`?) so it can rebuild reproducibly. Decide the fate of the stale
   `main_data/gpp_master_profiles.parquet` (regenerate from canonical, or retire).
2. **Verify `profile_present`.** Diff manifest flags vs the actual file sets in
   `profiles_oriented/` ∪ `profiles_clean/`. Quantify over- and under-claims per
   collection.
3. **manifest ↔ master.** Chase the 123 master-only pots and the 931 parquet/flag
   mismatches.
4. **Git.** Decide how to land (or unwind) the uncommitted repo reorganization; clean up
   the three stale `.claude/worktrees/`. Then, and only then, commit the amphora QC edits.
5. **`mask_status` integrity** (stretch). Cross-check `keep`/`no_mask`/`exclude` against
   actual masks in `segmentation_output/` on GDrive.

Once canonical stores are re-established, propagate the amphora QC removal (§5) into the
true profile store, and finally commit.
