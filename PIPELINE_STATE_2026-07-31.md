# Pipeline state: diagnosis, and a design parked until the next intake

*Written 2026-07-31, after the first segmentation-to-profiling run in about two
months. Not a plan of work. The corpus is at the end of a large intake and no
further one is expected soon, so the redesign in §4 is deliberately parked: it is
worth doing **if and when intake resumes**, and not before. §3 is the part worth
doing now, and it is small.*

---

## 1. The complaint

The pipeline works. Every stage does what it says. But coming back to it after two
months, it is hard to answer the simplest question — *what has been done to this
pot, and what still needs doing?* — without reconstructing the answer from several
places that may disagree. What saves the data is the QC steps, not the bookkeeping.

That is an accurate reading, and this session produced unusually clean evidence for
why.

## 2. Diagnosis: pipeline state is not stored, it is inferred

A pot's stage is currently reconstructed from the coincidence of **six** artefacts:

| | where it lives |
|---|---|
| `mask_status` | manifest |
| `mask_date` | manifest |
| `profile_present` | manifest |
| mask file | GDrive `segmentation_output/masks_retrained/` |
| segmentation status row | GDrive `segmentation_status_retrained.csv` |
| profile CSV | GDrive `profiles_oriented/` or `profiles_clean/` |

No field records the stage. Each script reconstructs "done" from a different subset
by a different rule. **Every failure this session was two of those six
disagreeing** — not one was a flaw in the science or in any single stage:

1. **`keep` vs ever-reviewed.** 737 pots carried `mask_status=keep` with a blank
   `mask_date`. Both review scripts stamp the date, so nothing that reviews could
   have written those rows; they predate tracked history. They included publication
   plate scans. 510 had been flagged into the profile store on the reasoning that
   `keep` means vetted — which is what ARCHITECTURE.md says it means, and which held
   for the other 78,471 keeps.
2. **CSV exists vs mask since changed.** 400 pots carried profiles from 2026-05-07;
   153 of their masks had since been hand-edited. A CSV on disk is not evidence that
   it matches the current mask.
3. **Status row vs mask deleted.** Requeueing a pot means clearing `mask_status` and
   deleting its mask — but Cell 3 skipped anything with a segmentation status row,
   so 231 requeued pots would never have been re-segmented.
4. **`mask_date` vs the review watermark.** The review tool skips
   `mask_date >= 2026-04-16` as "already decided this pass". Dating the 230 rejects
   with today's date therefore hid them from review *and* from segmentation.
5. **CSV exists vs vetted.** `flag_profiled.py` treats a valid CSV as sufficient,
   which is how 510 unvetted profiles were flagged.
6. **`original_path='na'` vs registered.** `na` is the corpus sentinel for unknown
   and is a truthy string, so intake read every hand-curated legacy row as already
   registered and skipped copying its image while reporting success.

Note the shape: each is a two-line fix, and each was invisible until something
downstream looked wrong. The system is not badly designed; it is **implicitly
stateful**.

### The counter-example worth generalising

One rule has never drifted: the parquet must contain exactly the
`profile_present=1` set. It holds because `build_all_profiles_parquet.py`
**refuses to write** rather than produce a drifted file. It is the only rule that
is mechanically enforced rather than merely documented, and it is the only one that
has never gone wrong.

## 3. Worth doing now (small, no migration)

Given no further intake, the dominant risk is not throughput — it is *returning
after months away and misreading the state*. That argues for visibility, not
schema change.

**A read-only status report.** One command printing the funnel — how many pots at
each stage — plus the handful of cross-checks that would have caught all six
failures above:

- `keep` with a blank `mask_date` (should be 0; was 737)
- `keep` + `profile_present=0` with no mask file
- `mask_status=''` with a mask still present (requeued but will be skipped)
- profile CSV present for a pot that is `profile_present=0`
- flagged pots with no CSV (the build already checks this; report it earlier)
- manifest row count vs files in OneDrive `originals/` (130,738 = 130,738 today)

It changes nothing and can be run before touching anything. Perhaps 100 lines.

**Two one-line hardenings already applied**, recorded here so they are not undone:
the mask *file* is now the authority in Cell 3, and `is_registered()` treats the
`na`/`no_data` sentinels as unset.

## 4. Parked: explicit state (only if intake resumes)

If a new collection arrives and the pipeline runs at volume again, the right fix is
to stop inferring state:

1. **A `pipeline_stage` column**, written only by the step that causes the
   transition, never by hand:
   `intake → needs_segmentation → needs_review → reviewed_keep → profiled → in_store`,
   plus `rejected` and `excluded`. This also retires the overloaded blank
   `mask_status`, which currently means both *never segmented* and *cleared for
   resegmentation* — the ambiguity behind question 3 above.
2. **Provenance on derived artefacts.** Record the mask's md5 in the profile CSV.
   "Is this profile stale?" becomes a comparison rather than a judgement; failure 2
   would have been detected in seconds.
3. **Preconditions asserted at every step**, in the manner of the parquet build:
   profiling refuses a pot whose mask md5 does not match; flagging refuses a pot
   with no recorded review.

**Migration** would derive the initial stage from the six artefacts we already have
— the same reconstruction done ad hoc this session, done once and written down.

**Honest counter-argument.** A stage column is a seventh thing that can fall out of
sync, and it only helps if scripts write it and humans never do. At 131,563 rows the
migration is real work. That is precisely why it should wait for a moment when the
pipeline is running at volume and the cost is amortised, rather than being done to a
corpus that is about to sit still.

## 5. What is not the problem

The QC steps are not compensating for a weak pipeline. They catch things no
bookkeeping can: foreshortened photographs, group shots, plate scans, masks that
swallow the background. Rejection rates — 5.1 % (hydria), 14.0 % (stamnos), 19.4 %
(this session) — reflect source photography, not pipeline defects. The aim of any
reorganisation is to spend that attention on pots rather than on working out what
happened.
