# Colab Pillow / NumPy Dependency Issue — Investigation Log

*Written: 2026-03-31*

---

## Summary

The profiling pipeline (`profiling_pipeline.ipynb`) has failed repeatedly in Google Colab due to incompatible versions of Pillow and NumPy. Despite multiple fix attempts across several sessions, the pipeline has not yet completed a clean end-to-end run. This document records the best current understanding of the problem and every approach tried.

---

## The Environment

Google Colab (free tier, Python 3.12) pre-installs a set of packages at runtime startup. Relevant to this issue:

- **Pillow**: Colab ships with `_imaging.so` (the C extension) built for **11.3.0**, but the Python wrapper files (`PIL/*.py`) appear to be from **12.1.1** — or vice versa — depending on what pip has cached.
- **NumPy**: Colab has NumPy at approximately 2.x. The C extension (`.so` files) and the Python wrapper files can get out of sync when pip touches numpy.
- **Gradio** (pre-installed by Colab): requires `pillow<12.0`, which prevents pip from cleanly upgrading Pillow.
- **TensorFlow** (pre-installed): requires `numpy<2.2.0`, which creates conflicts if numpy is upgraded.

The fundamental problem is that **Colab's pre-installed environment has mismatched binary (.so) and Python (.py) files for both Pillow and NumPy**, and pip interventions tend to make things worse because they can upgrade the Python wrapper files without rebuilding the C extensions.

---

## Error 1: `ImportError: cannot import name '_Ink' from 'PIL._typing'`

### Where it appears
Cell 3 (load model), triggered by `from DeepLabV3Plus import Deeplabv3Plus`, which internally imports `PIL.ImageFont` → `PIL.ImageText` → `from ._typing import _Ink`.

### Root cause
`PIL/ImageText.py` (from Pillow 12.x) imports `_Ink` from `PIL/_typing.py`. However, the `_typing.py` on disk is from an older version of Pillow that does not define `_Ink`. This means the Python files are partially from different Pillow versions — a partial upgrade left the environment in an inconsistent state.

### Attempts

| # | Approach | Result |
|---|----------|--------|
| 1 | `!pip install Pillow>=10.4.0` | Downgraded Pillow Python files → broke NumPy C extensions |
| 2 | `!pip install Pillow<10` | Same — NumPy breakage |
| 3 | `!pip install --upgrade Pillow` | Installed 12.1.1 Python files but `_imaging.so` still 11.3.0; `_Ink` error persisted |
| 4 | `!pip install --force-reinstall Pillow` | Same as above — `.so` not replaced |
| 5 | `!pip install Pillow==11.3.0` | Python cache still had 12.1.1 files; error persisted |
| 6 | Patch `PIL.__version__` to match C extension in Cell 1 | Ran without error in Cell 1, but `_Ink` error still appeared in Cell 3 — patching `__version__` does not affect `_typing.py` |
| 7 | Patch `PIL._typing._Ink` directly in Cell 1 before any other PIL import | Cell 1 printed `Patched PIL._typing._Ink` — appeared to work — but Cell 2's `!pip install --upgrade Pillow` then broke NumPy |

---

## Error 2: `ImportError: cannot import name '_center' from 'numpy._core.umath'`

### Where it appears
Cell 4 (Phase 1), when importing `pipeline_helpers` (which imports `numpy`), or Cell 3.

### Root cause
Same mechanism as the Pillow issue: NumPy's Python wrapper (`numpy/_core/strings.py`) imports `_center` from `numpy/_core/umath`, but the compiled `umath.so` does not export `_center`. This happens because pip upgraded the NumPy Python files to 2.4.4 without recompiling the C extension, or vice versa.

The trigger is `!pip install --upgrade Pillow` in Cell 2 — pip resolves Pillow's dependencies and as a side effect reinstalls or upgrades NumPy, breaking the C extension / Python wrapper consistency.

---

## Current Best Understanding

The Colab runtime has a fragile pre-installed environment where:
1. Multiple packages (Pillow, NumPy) have mismatched C extension and Python wrapper versions.
2. Any `pip install` that touches these packages risks worsening the mismatch.
3. `gradio` (pre-installed, not removable) pins Pillow to `<12`, which means pip will never produce a clean Pillow install.
4. `tensorflow` (pre-installed) pins NumPy to `<2.2`, same problem.

The **correct fix** is almost certainly one of:
1. **Do not touch Pillow or NumPy in Cell 2 at all.** Remove `--upgrade Pillow` (and any numpy pin) from the install cell. Colab's default environment, while mismatched, may be patchable in-memory (via the `_Ink` patch in Cell 1) without breaking NumPy.
2. **Use a Colab runtime with a clean environment** — e.g. by installing from scratch in a custom Docker image, or using Colab Pro with a pinned environment.
3. **Downgrade the install cell to only install packages that don't touch Pillow/NumPy** — i.e. `albumentations`, `fdasrsf`, `rembg`, `onnxruntime` without `--upgrade Pillow`.

The last thing attempted (approach 7 above) is the closest to working. The remaining step is to test whether removing `--upgrade Pillow` from Cell 2 allows Cell 1's `_Ink` patch to survive into Cell 3 without NumPy being broken.

---

## Recommended Next Step

Update Cell 2 to:
```python
!pip install albumentations fdasrsf rembg onnxruntime -q
!apt-get install -y rclone -q
```
(No Pillow upgrade. Cell 1's patch adds `_Ink` in-memory. If `rembg` or `albumentations` installs a conflicting Pillow, add `--no-deps` to their installs as a fallback.)

Then: Runtime → Restart and run all, and check whether Cell 1 prints `Patched PIL._typing._Ink` and Cell 3 loads the model without error.

---

## Files Modified During Debugging

- `scripts/profiling_pipeline.ipynb` — Cell 1 and Cell 2 edited multiple times
- `scripts/pipeline_helpers.py` — created fresh this session, not directly related to this issue

*End of log.*
