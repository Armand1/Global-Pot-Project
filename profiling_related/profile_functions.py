#!/opt/homebrew/bin/python3.9
"""
profile_functions.py — Clean profiling pipeline functions.

Takes approved segmentation masks and produces symmetrized, Procrustes-aligned
pot profiles. Replaces legacy binarization-based pipeline.

See profiling_pipeline_redesign.md for design rationale.
"""

import csv
import numpy as np
from copy import deepcopy
from scipy.ndimage import uniform_filter1d
from scipy.signal import savgol_filter, find_peaks
from scipy.spatial import ConvexHull
from skimage import measure
from PIL import Image
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import fdasrsf.curve_functions as cf
from numpy import zeros, sqrt, fabs, cos, sin, tile, inf
from joblib import Parallel, delayed


# ── Contour extraction from mask ────────────────────────────────────────────

def contour_from_mask(mask_path, n_points=750):
    """Extract outline contour from a binary mask PNG.

    Masks are black-on-white (pot=0, background=255).
    Returns the longest contour nearest the image centre,
    reparameterised to n_points.

    Returns:
        x, y: contour coordinates in pixel space, or (None, None) on failure
    """
    mask_img = np.array(Image.open(mask_path).convert('L'))
    h, w = mask_img.shape

    # Pot pixels are black (0) in our masks
    binary = (mask_img < 128).astype(float)

    contours = measure.find_contours(binary, 0.5)
    if not contours:
        return None, None

    # Filter: must span at least 1/20th of image in each dimension
    min_x = w / 20
    min_y = h / 20
    valid = []
    for c in contours:
        x_range = c[:, 1].max() - c[:, 1].min()
        y_range = c[:, 0].max() - c[:, 0].min()
        if x_range >= min_x and y_range >= min_y:
            valid.append(c)

    if not valid:
        return None, None

    # Pick contour with midpoint closest to image centre
    cx, cy = w / 2, h / 2
    best = min(valid, key=lambda c:
               (c[:, 1].mean() - cx)**2 + (c[:, 0].mean() - cy)**2)

    x, y = reparam(best[:, 1], best[:, 0], n_points)
    return x, y


# ── Arc-length reparameterisation ────────────────────────────────────────────

def reparam(x, y, n_points):
    """Reparameterise curve to n_points equally spaced by arc length."""
    pts = np.column_stack([x, y])
    dp = np.diff(pts, axis=0)
    cum = np.zeros(len(dp) + 1)
    cum[1:] = np.cumsum(np.sqrt(np.sum(dp * dp, axis=1)))
    new_pts = np.linspace(0, cum[-1], int(n_points))
    new_x = np.interp(new_pts, cum, pts[:, 0])
    new_y = np.interp(new_pts, cum, pts[:, 1])
    return new_x, new_y


# ── Curvature ────────────────────────────────────────────────────────────────

def get_curvature(x, y):
    """Compute curvature along a curve."""
    dx = np.gradient(x)
    dy = np.gradient(y)
    d2x = np.gradient(dx)
    d2y = np.gradient(dy)
    cv = np.abs(dx * d2y - d2x * dy) / ((dx * dx + dy * dy) ** 1.5)
    cv[np.isnan(cv)] = np.inf
    return cv


# ── Contour splitting ───────────────────────────────────────────────────────

def find_centre(x, y):
    """Find centre of pot by looking at the middle vertical third."""
    yc = min(y) + (max(y) - min(y)) / 2
    tnth = max(y) - (max(y) - min(y)) / 10
    coords = np.where((np.array(y) < tnth) & (np.array(y) > yc))[0]
    xc = (min(np.array(x)[coords])
          + (max(np.array(x)[coords]) - min(np.array(x)[coords])) / 2)
    return xc, yc, coords


def get_contour_side(X, Y):
    """Split a closed contour into left and right halves."""
    try:
        xc, yc, coords = find_centre(X, Y)

        tnth = min(X) + (max(X) - min(X)) / 10
        lb = xc - tnth
        ub = xc + tnth
        rng = np.where((X >= lb) & (X <= ub))[0]

        lb_y = min(Y) + ((max(Y) - min(Y)) / 3)
        ub_y = min(Y) + (2 * (max(Y) - min(Y)) / 3)

        ktop = np.argmax(Y[rng])
        top_pnt = rng[ktop]
        kbot = np.argmin(Y[rng])
        bot_pnt = rng[kbot]

        mx_pnt = max(top_pnt, bot_pnt)
        mn_pnt = min(top_pnt, bot_pnt)

        if np.abs(Y[mx_pnt] - Y[mn_pnt]) < (np.max(Y) - np.min(Y)) / 5:
            mn_pnt = np.argmin(Y)
            mx_pnt = np.argmax(Y)

        xs1 = list(X[mn_pnt:mx_pnt])
        ys1 = list(Y[mn_pnt:mx_pnt])
        xs2 = list(X)[mx_pnt:] + list(X)[:mn_pnt]
        ys2 = list(Y)[mx_pnt:] + list(Y)[:mn_pnt]
    except:
        mn_pnt = np.argmin(Y)
        mx_pnt = np.argmax(Y)
        mx = max(mx_pnt, mn_pnt)
        mn = min(mx_pnt, mn_pnt)
        xs1 = list(X[mn:mx])
        ys1 = list(Y[mn:mx])
        xs2 = list(X[mx - 1:]) + list(X[:mn])
        ys2 = list(Y[mx - 1:]) + list(Y[:mn])

    if (len(xs1) == 0) or (len(xs2) == 0):
        mn_pnt = np.argmin(Y)
        mx_pnt = np.argmax(Y)
        mx = max(mx_pnt, mn_pnt)
        mn = min(mx_pnt, mn_pnt)
        xs1 = list(X[mn:mx])
        ys1 = list(Y[mn:mx])
        xs2 = list(X[mx - 1:]) + list(X[:mn])
        ys2 = list(Y[mx - 1:]) + list(Y[:mn])

    return xs1, ys1, xs2, ys2


def edit_ends(x1, y1, x2, y2, xc):
    """Ensure both contour sides start/end at centre and classify as L/R."""
    if y1[0] < y1[-1]:
        x1.reverse(); y1.reverse()
    if y2[0] < y2[-1]:
        x2.reverse(); y2.reverse()

    if min(x1) < min(x2):
        xL, yL = deepcopy(x1), deepcopy(y1)
        xR, yR = deepcopy(x2), deepcopy(y2)
    else:
        xR, yR = deepcopy(x1), deepcopy(y1)
        xL, yL = deepcopy(x2), deepcopy(y2)

    new_Lx = [xc]
    new_Ly = [yL[0]]
    new_Lx.extend(list(np.array(list(xL))[list(np.where(xL < xc)[0])]))
    new_Ly.extend(list(np.array(list(yL))[list(np.where(xL < xc)[0])]))
    new_Lx.append(xc)
    new_Ly.append(yL[-1])

    new_Rx = [xc]
    new_Ry = [yR[0]]
    new_Rx.extend(list(np.array(list(xR))[list(np.where(xR > xc)[0])]))
    new_Ry.extend(list(np.array(list(yR))[list(np.where(xR > xc)[0])]))
    new_Rx.append(xc)
    new_Ry.append(yR[-1])

    return new_Lx, new_Ly, new_Rx, new_Ry


# ── Adaptive truncation ─────────────────────────────────────────────────────

def adaptive_truncate(x, y, search_fraction=0.15, min_cut_fraction=0.03,
                      smooth_window=5):
    """Adaptively truncate top and bottom of a symmetric pot contour.

    Replaces the fixed-proportion cut_ends(). Searches for the first local
    maximum in width near each end of the pot. Falls back to a minimal
    fixed cut if none is found.

    Args:
        x, y: closed contour coordinates (after symmetrization, before rescale)
        search_fraction: fraction of height to search from each end (default 0.25)
        min_cut_fraction: fallback minimal cut fraction (default 0.03)
        smooth_window: smoothing window for width profile (default 7)

    Returns:
        new_x, new_y: truncated contour (lists)
    """
    x = np.array(x, dtype=float)
    y = np.array(y, dtype=float)

    y_min, y_max = y.min(), y.max()
    height = y_max - y_min
    if height == 0:
        return list(x), list(y)

    # Build width profile: x extent at sampled y levels
    n_samples = 200
    y_levels = np.linspace(y_min, y_max, n_samples)
    widths = np.zeros(n_samples)
    tol = height / n_samples

    for i, yl in enumerate(y_levels):
        nearby = np.abs(y - yl) < tol
        if nearby.any():
            widths[i] = x[nearby].max() - x[nearby].min()

    widths_s = uniform_filter1d(widths, smooth_window)

    # Search bottom end (near y_min, low indices)
    bot_zone = int(n_samples * search_fraction)
    y_cut_bot = y_min + height * min_cut_fraction  # fallback
    for i in range(1, bot_zone - 1):
        if widths_s[i] > widths_s[i - 1] and widths_s[i] > widths_s[i + 1]:
            y_cut_bot = y_levels[i]
            break

    # Search top end (near y_max, high indices)
    y_cut_top = y_max - height * min_cut_fraction  # fallback
    for i in range(n_samples - 2, n_samples - bot_zone, -1):
        if widths_s[i] > widths_s[i - 1] and widths_s[i] > widths_s[i + 1]:
            y_cut_top = y_levels[i]
            break

    # Keep original body contour, only flatten at cut levels.
    # Walk the contour: where it crosses a cut level, interpolate to
    # find the exact crossing point. Keep all points between cut levels.
    # The gaps at top and bottom become flat horizontal lines.
    n = len(x)
    new_x = []
    new_y = []

    for i in range(n):
        i_next = (i + 1) % n
        yi, yi_next = y[i], y[i_next]
        xi, xi_next = x[i], x[i_next]
        inside_i = y_cut_bot <= yi <= y_cut_top
        inside_next = y_cut_bot <= yi_next <= y_cut_top

        if inside_i:
            new_x.append(xi)
            new_y.append(yi)

        # Check for crossing a cut level between this point and the next
        if inside_i != inside_next:
            # Find which cut level we're crossing
            if yi < y_cut_bot or yi_next < y_cut_bot:
                y_cut = y_cut_bot
            else:
                y_cut = y_cut_top
            # Interpolate x at the cut level
            dy = yi_next - yi
            if abs(dy) > 1e-12:
                t = (y_cut - yi) / dy
                x_interp = xi + t * (xi_next - xi)
            else:
                x_interp = (xi + xi_next) / 2
            new_x.append(x_interp)
            new_y.append(y_cut)

    # Close the contour
    if new_x and (new_x[-1] != new_x[0] or new_y[-1] != new_y[0]):
        new_x.append(new_x[0])
        new_y.append(new_y[0])

    return new_x, new_y


# ── Rescaling ────────────────────────────────────────────────────────────────

def rescale(x, y, scaledHeightWidth=3, scaleDirection="both"):
    """Rescale contour to fit within ±scaledHeightWidth/2, centred at origin."""
    if not isinstance(x, np.ndarray):
        x = np.array(x)
    if not isinstance(y, np.ndarray):
        y = np.array(y)

    if scaleDirection == "height":
        p = max(y) - min(y)
    elif scaleDirection == "width":
        p = max(x) - min(x)
    else:
        p = max(max(y) - min(y), max(x) - min(x))

    if p == 0:
        return x, y

    q = p / scaledHeightWidth
    x_ = x / q
    y_ = y / q
    x_ = x_ - (min(x_) + (max(x_) - min(x_)) / 2)
    y_ = y_ - (min(y_) + (max(y_) - min(y_)) / 2)
    return x_, y_


# ── SRVF / Karcher mean ─────────────────────────────────────────────────────

class fdacurve:
    """Curve alignment via SRVF framework. Wraps fdasrsf functions."""

    def __init__(self, beta1, mode="O", scale=False):
        self.mode = mode
        self.scale = scale

        K = beta1.shape[2]
        n = beta1.shape[0]
        N = beta1.shape[1]
        q = zeros((n, N, K))
        for ii in range(K):
            a = -cf.calculatecentroid(beta1[:, :, ii])
            beta1[:, :, ii] += tile(a, (N, 1)).T
            q[:, :, ii] = cf.curve_to_q(beta1[:, :, ii], self.mode)[0]

        self.q = q
        self.beta = beta1

    def karcher_mean(self, parallel=False, cores=-1, method="DP"):
        """Compute Karcher mean of curves in SRVF space."""
        n, T, N = self.beta.shape

        modes = ["O", "C"]
        mode = [i for i, x in enumerate(modes) if x == self.mode]
        mode = mode[0] if mode else 0

        mu = self.q[:, :, 0]
        betamean = self.beta[:, :, 0]
        itr = 0

        gamma = zeros((T, N))
        maxit = 20
        sumd = zeros(maxit + 1)
        v = zeros((n, T, N))
        normvbar = zeros(maxit + 1)

        delta = 0.5
        tolv = 1e-4
        told = 5 * 1e-3

        print("Computing Karcher Mean of %d curves in SRVF space.." % N)
        while itr < maxit:
            print("updating step: %d" % (itr + 1))

            mu = mu / sqrt(cf.innerprod_q2(mu, mu))
            if mode == 1:
                self.basis = cf.find_basis_normal(mu)
            else:
                self.basis = []

            sumd[0] = inf
            sumd[itr + 1] = 0
            out = Parallel(n_jobs=cores)(
                delayed(karcher_calc)(
                    self.beta[:, :, nn], self.q[:, :, nn],
                    betamean, mu, self.basis, mode, method,
                ) for nn in range(N)
            )
            v = zeros((n, T, N))
            for i in range(N):
                v[:, :, i] = out[i][0]
                sumd[itr + 1] += out[i][1] ** 2

            sumv = v.sum(axis=2)
            vbar = sumv / float(N)
            normvbar[itr] = sqrt(cf.innerprod_q2(vbar, vbar))
            normv = normvbar[itr]

            if normv > tolv and fabs(sumd[itr + 1] - sumd[itr]) > told:
                mu = (cos(delta * normvbar[itr]) * mu
                      + sin(delta * normvbar[itr]) * vbar / normvbar[itr])
                if mode == 1:
                    mu = cf.project_curve(mu)
                x = cf.q_to_curve(mu)
                a = -1 * cf.calculatecentroid(x)
                betamean = x + tile(a, [T, 1]).T
            else:
                break
            itr += 1

        self.q_mean = mu
        self.beta_mean = betamean
        self.v = v
        self.qun = sumd[0:(itr + 1)]
        self.E = normvbar[0:(itr + 1)]

    def srvf_align(self, parallel=False, cores=-1, method="DP"):
        """Align curves to Karcher mean."""
        n, T, N = self.beta.shape

        modes = ["O", "C"]
        mode = [i for i, x in enumerate(modes) if x == self.mode]
        mode = mode[0] if mode else 0

        if not hasattr(self, 'beta_mean'):
            self.karcher_mean()

        self.qn = zeros((n, T, N))
        self.betan = zeros((n, T, N))
        self.gams = zeros((T, N))
        centroid2 = cf.calculatecentroid(self.beta_mean)
        self.beta_mean = self.beta_mean - tile(centroid2, [T, 1]).T

        out = Parallel(n_jobs=-1)(
            delayed(cf.find_rotation_and_seed_coord)(
                self.beta_mean, self.beta[:, :, nn],
                closed=mode, rotation=False, method=method,
            ) for nn in range(N)
        )

        for ii in range(N):
            self.gams[:, ii] = out[ii][3]
            self.qn[:, :, ii] = out[ii][1]
            self.betan[:, :, ii] = out[ii][0]


def karcher_calc(beta, q, betamean, mu, basis, closed, method):
    """Compute shooting vector from mu to q."""
    w, d = cf.inverse_exp_coord(betamean, beta, closed, method)
    if closed == 0:
        v = w
    else:
        v = cf.project_tangent(w, q, basis)
    return (v, d)


def compute_kmean(curves, scale=True):
    """Compute Karcher mean of a set of curves."""
    beta = deepcopy(curves)
    obj_c = fdacurve(beta, mode="O", scale=scale)
    obj_c.srvf_align()
    # Note: srvf_align calls karcher_mean internally
    km = obj_c.beta_mean
    return list(km[1]), list(km[0])


# ── Symmetrization ───────────────────────────────────────────────────────────

def symmetrize_profile(x, y, sideReparamPoints=200, KarcherMeanScale=True,
                       reparamPoints=250, scaledHeightWidth=3,
                       scaleDirection="both",
                       search_fraction=0.15, min_cut_fraction=0.03):
    """Symmetrize a pot contour.

    Splits into L/R halves, computes Karcher mean, reflects,
    adaptively truncates, rescales, and reparameterises.

    Args:
        x, y: closed contour in pixel coordinates
        sideReparamPoints: points per side for Karcher mean (default 200)
        KarcherMeanScale: scale curves before Karcher mean (default True)
        reparamPoints: final output points (default 250)
        scaledHeightWidth: final scale (default 3, giving ±1.5)
        scaleDirection: "both", "height", or "width"
        search_fraction: adaptive truncation search zone (default 0.25)
        min_cut_fraction: adaptive truncation fallback cut (default 0.03)

    Returns:
        final_x, final_y: symmetrized profile (reparamPoints points)
    """
    # 1) Rescale so height = 1
    h = max(y) - min(y)
    if h == 0:
        return None, None
    x_s = x / h
    y_s = y / h

    # 2) Width for later reflection
    m = max(x_s) - min(x_s)

    # 3) Find centre at the top
    ub = max(y_s) - ((max(y_s) - min(y_s)) / 6)
    x_ = x_s[np.where(y_s > ub)[0]]
    xcu = max(x_) - ((max(x_) - min(x_)) / 2)

    # 4) Split into L/R
    xL1, yL1, xR1, yR1 = get_contour_side(x_s, y_s)
    x_L, y_L, x_R, y_R = edit_ends(xL1, yL1, xR1, yR1, xcu)

    # 5) Reparameterise both sides
    xLr, yLr = reparam(x_L, y_L, sideReparamPoints)
    xRr, yRr = reparam(x_R, y_R, sideReparamPoints)

    # 6) Reflect left side, both start from 0
    xLr = -1 * xLr
    xLr = xLr - min(xLr)
    xRr = xRr - min(xRr)

    # 7) Pack into array for Karcher mean
    curves = np.zeros((2, sideReparamPoints, 2))
    curves[0, :, 0] = yLr
    curves[1, :, 0] = xLr
    curves[0, :, 1] = yRr
    curves[1, :, 1] = xRr

    # 8) Karcher mean of L and R
    xm, ym = compute_kmean(curves, scale=KarcherMeanScale)

    # Orient Karcher mean to match the original right side, then reverse
    # so the closed contour starts at the mouth (high y) not the base.
    corr_fwd = np.corrcoef(ym, yRr)[0, 1]
    corr_rev = np.corrcoef(ym[::-1], yRr)[0, 1]
    if corr_rev > corr_fwd:
        xm = xm[::-1]
        ym = ym[::-1]
    xm = xm[::-1]
    ym = ym[::-1]
    ym = -np.array(ym)

    # 9) Rescale Karcher mean so height = 1
    km_h = max(ym) - min(ym)
    if km_h == 0:
        return None, None
    xm_s = xm / km_h
    ym_s = ym / km_h

    # 10) Trim to valid range
    coords = np.where(xm_s >= min(xm_s))[0]
    xm_s = xm_s[coords]
    ym_s = ym_s[coords]

    # 11) Reflect to create full symmetric contour
    xm_L = (-1 * xm_s) + (max(xm_s) - min(-1 * (xm_s))) - m
    coords = np.where(xm_L < min(xm_s))[0]
    xm_L = xm_L[coords]
    ym_L = ym_s[coords]

    # 12) Assemble closed contour
    new_x = list(xm_s) + list(xm_L[::-1])
    new_y = list(ym_s) + list(ym_L[::-1])
    if new_x[-1] != new_x[0]:
        new_x.append(new_x[0])
        new_y.append(new_y[0])

    # 13) Adaptive truncation (replaces cut_ends)
    new_x, new_y = adaptive_truncate(
        new_x, new_y,
        search_fraction=search_fraction,
        min_cut_fraction=min_cut_fraction,
    )

    # 14) Rescale to standard units and reparameterise
    new_xs, new_ys = rescale(
        np.array(new_x), np.array(new_y),
        scaledHeightWidth=scaledHeightWidth,
        scaleDirection=scaleDirection,
    )
    final_x, final_y = reparam(new_xs, new_ys, n_points=reparamPoints)

    # Rotate so point 0 is at top-centre (x≈0, y=max)
    fa = np.array(final_x)
    fy = np.array(final_y)
    y_max = np.max(fy)
    y_thresh = y_max - 0.1 * (y_max - np.min(fy))
    top_mask = fy >= y_thresh
    top_idx = np.where(top_mask)[0]
    best = top_idx[np.argmin(np.abs(fa[top_idx]))]
    final_x = np.roll(fa, -best)
    final_y = np.roll(fy, -best)

    return final_x, final_y


# ── Base detection (for vertical-pipeline QC diagnostic) ───────────────────

def _trim_to_linear(run, x, y, max_residual=0.01):
    """Trim a candidate base run to its largest linear sub-run.

    Walks outward from the most-bottom point of the run, keeping points
    only while the accumulating sub-run's least-squares line fit has RMS
    residual below max_residual. A real flat base fits a line essentially
    perfectly; bulgy lower-body curves above the base corner do not.
    """
    if len(run) < 3:
        return list(run)
    seed_local = int(np.argmax(y[run]))
    indices = [run[seed_local]]

    def passes(idx_list):
        bx = x[idx_list]
        by = y[idx_list]
        if bx.max() - bx.min() < 1e-6:
            return False
        coeffs = np.polyfit(bx, by, 1)
        pred = np.polyval(coeffs, bx)
        return float(np.sqrt(np.mean((by - pred) ** 2))) < max_residual

    for j in range(seed_local + 1, len(run)):
        cand = indices + [run[j]]
        if passes(cand):
            indices = cand
        else:
            break
    for j in range(seed_local - 1, -1, -1):
        cand = [run[j]] + indices
        if passes(cand):
            indices = cand
        else:
            break
    return indices


def find_base_segment(x, y, max_tangent_deg=15.0, bottom_fraction=0.5,
                      min_run_length=3, max_linear_residual=0.01):
    """Identify the base as the most-bottom flat (linear) contour run.

    Uses local tangent angle (central difference) per point. Base points
    have ~horizontal tangent; wall points have ~vertical tangent. Finds
    contiguous horizontal-tangent runs (with closed-contour wraparound),
    trims each to its largest linear sub-run, restricts to runs whose
    mean y lies in the bottom fraction of the profile, returns the
    most-bottom survivor.

    For round-bottoms or pointy bases with no flat segment, falls back
    to a single-point seed at argmax(y).
    """
    x = np.asarray(x)
    y = np.asarray(y)
    N = len(x)
    if N < 3:
        return np.array([0])

    x_p = np.concatenate([[x[-1]], x, [x[0]]])
    y_p = np.concatenate([[y[-1]], y, [y[0]]])
    tx = (x_p[2:] - x_p[:-2]) * 0.5
    ty = (y_p[2:] - y_p[:-2]) * 0.5
    angles = np.abs(np.arctan2(ty, tx))
    angles = np.minimum(angles, np.pi - angles)
    is_horizontal = angles < np.radians(max_tangent_deg)

    if not is_horizontal.any():
        return np.array([int(np.argmax(y))])

    runs = []
    in_run = False
    start = 0
    for i in range(N):
        if is_horizontal[i] and not in_run:
            in_run = True
            start = i
        elif not is_horizontal[i] and in_run:
            in_run = False
            runs.append(list(range(start, i)))
    if in_run:
        runs.append(list(range(start, N)))
    if (len(runs) >= 2
            and runs[0][0] == 0 and runs[-1][-1] == N - 1):
        merged = runs[-1] + runs[0]
        runs = runs[1:-1] + [merged]

    trimmed = [_trim_to_linear(r, x, y, max_residual=max_linear_residual)
               for r in runs]

    y_min, y_max = y.min(), y.max()
    height = y_max - y_min
    if height <= 0:
        return np.array([int(np.argmax(y))])
    y_threshold = y_max - bottom_fraction * height
    candidates = [r for r in trimmed
                  if len(r) >= min_run_length
                  and np.mean(y[r]) >= y_threshold]
    if not candidates:
        return np.array([int(np.argmax(y))])

    best = max(candidates, key=lambda r: np.mean(y[r]))
    return np.array(best)


def base_diagnostic(x, y, max_tangent_deg=15.0):
    """Return (base_idx, slope_deg, width, n_base) for QC overlay.

    slope_deg: slope of linear fit through detected base points, in
        degrees (0 = horizontal). NaN if no usable base found.
    width: x-extent of base segment.
    """
    x = np.asarray(x)
    y = np.asarray(y)
    base_idx = find_base_segment(x, y, max_tangent_deg=max_tangent_deg)
    n = len(base_idx)
    if n < 2:
        return base_idx, float('nan'), 0.0, n
    bx = x[base_idx]
    by = y[base_idx]
    width = float(bx.max() - bx.min())
    if width < 1e-6:
        return base_idx, float('nan'), width, n
    slope = float(np.polyfit(bx, by, 1)[0])
    slope_deg = float(np.degrees(np.arctan(slope)))
    return base_idx, slope_deg, width, n


# ── QC metrics for segmentation/profile sanity ─────────────────────────────

def mask_lr_asymmetry(mask):
    """Bilateral asymmetry of a binary mask.

    Splits the mask by the vertical line through its centroid; returns
    |L - R| / (L + R) in [0, 1]. ~0 for a centred bilateral pot;
    elevated when one side has more pot pixels than the other (one-sided
    decoration captured by mask, half-masked pot, asymmetric handle).

    This is the only metric that requires the raw mask — once the
    profile has been symmetrized the L/R asymmetry is gone. Must be
    computed inside the run, not from the saved CSV.

    Args:
        mask: 2D binary array, pot pixels = 1 (or > 0)
    Returns:
        float in [0, 1], NaN on empty mask
    """
    mask = np.asarray(mask, dtype=float)
    total = float(mask.sum())
    if total <= 0:
        return float('nan')
    cols = np.arange(mask.shape[1])
    cx = float((mask.sum(axis=0) * cols).sum() / total)
    cx_int = int(round(cx))
    cx_int = max(0, min(mask.shape[1], cx_int))
    L = float(mask[:, :cx_int].sum())
    R = float(mask[:, cx_int:].sum())
    denom = L + R
    if denom <= 0:
        return float('nan')
    return abs(L - R) / denom


def curvature_integral(x, y):
    """Sum of |curvature| along the profile (finite values only)."""
    cv = get_curvature(np.asarray(x), np.asarray(y))
    cv = cv[np.isfinite(cv)]
    return float(cv.sum())


def n_width_extrema(x, y, n_levels=100, smooth_window=9):
    """Count local extrema (max + min) in width(y).

    Samples width(y) = max(x) - min(x) at level y, at n_levels equally
    spaced y-values, applies Savitzky-Golay smoothing, counts local
    maxima and minima with scipy.signal.find_peaks. A smooth single-body
    pot has 0-1 extrema; lobed/scalloped/lid profiles have many more.

    Args:
        x, y: closed symmetrized contour
        n_levels: y-sampling resolution
        smooth_window: Savitzky-Golay window (odd)
    Returns:
        int (0 if profile too small to evaluate)
    """
    x = np.asarray(x)
    y = np.asarray(y)
    if len(x) < 5:
        return 0
    y_min, y_max = y.min(), y.max()
    if y_max - y_min < 1e-6:
        return 0
    y_levels = np.linspace(y_min, y_max, n_levels)
    tol = (y_max - y_min) / n_levels
    widths = np.zeros(n_levels)
    for i, yl in enumerate(y_levels):
        nearby = np.abs(y - yl) < tol
        if nearby.any():
            widths[i] = x[nearby].max() - x[nearby].min()

    nz = np.where(widths > 0)[0]
    if len(nz) < smooth_window:
        return 0
    widths = widths[nz[0]:nz[-1] + 1]
    if len(widths) < smooth_window:
        return 0
    sm = savgol_filter(widths, smooth_window, polyorder=2)
    peaks_max, _ = find_peaks(sm)
    peaks_min, _ = find_peaks(-sm)
    return int(len(peaks_max) + len(peaks_min))


def convex_hull_ratio(x, y):
    """Ratio of convex hull area to polygon area for the closed profile.

    ~1.0 for smooth convex profiles. > 1 when the profile has concave
    defects (notches, lobes, lid constrictions, missing chunks). NaN on
    degenerate input.
    """
    x = np.asarray(x)
    y = np.asarray(y)
    pts = np.column_stack([x, y])
    if len(pts) < 3:
        return float('nan')
    poly = abs(0.5 * float(np.sum(x * np.roll(y, -1) - np.roll(x, -1) * y)))
    if poly < 1e-9:
        return float('nan')
    try:
        hull = ConvexHull(pts)
        return float(hull.volume / poly)
    except Exception:
        return float('nan')


def mouth_offset(x, y):
    """Ratio of start-point x to max x at the mouth.

    For a correct profile, point 0 is at the right edge of the mouth,
    so x[0] ≈ max(x) and the ratio ≈ 1.  When the contour splitting
    placed the start partway across the rim, x[0] ≈ 0 and the ratio
    is near 0.  Returns NaN on degenerate input.
    """
    x = np.asarray(x, dtype=float)
    x_max = np.max(np.abs(x))
    if x_max < 1e-9:
        return float('nan')
    return float(x[0] / x_max)


# ── Composite QC image ──────────────────────────────────────────────────────

def render_composite(orig_path, raw_x, raw_y, final_x, final_y,
                     output_path, gpp_no="",
                     show_base_diagnostic=False):
    """Render two-panel QC composite image.

    Left panel:  original photograph with filled semi-transparent green
                 polygon showing the raw contour.
    Right panel: final profile as filled green polygon on white background.
                 If show_base_diagnostic is True, also overlays the
                 detected base segment in red and prints its slope (deg).

    Args:
        orig_path: path to original photograph
        raw_x, raw_y: raw contour in pixel coordinates
        final_x, final_y: final profile in standardized coords
        output_path: where to save the composite JPG
        gpp_no: pot identifier for title
        show_base_diagnostic: draw detected base + slope on right panel
    """
    orig = np.array(Image.open(orig_path).convert('RGB'))
    img_h, img_w = orig.shape[:2]

    # Figure: two panels, left sized to image aspect ratio, right square
    aspect = img_w / img_h
    panel_h = 6  # inches
    fig, (ax1, ax2) = plt.subplots(
        1, 2,
        figsize=(panel_h * aspect + panel_h + 1, panel_h),
        gridspec_kw={'width_ratios': [aspect, 1]},
    )

    # Left panel: original + raw contour
    ax1.imshow(orig)
    ax1.fill(raw_x, raw_y, color='#00cc00', alpha=0.35, edgecolor='#00aa00',
             linewidth=1)
    ax1.set_title(gpp_no, fontsize=11, fontfamily='monospace')
    ax1.axis('off')

    # Right panel: final profile
    ax2.fill(final_x, final_y, color='#00cc00', alpha=0.6,
             edgecolor='#00aa00', linewidth=1.5)
    ax2.set_aspect('equal')
    margin = 0.3
    ax2.set_xlim(-1.5 - margin, 1.5 + margin)
    ax2.set_ylim(-1.5 - margin, 1.5 + margin)
    # No invert_yaxis here. Profile y increases from foot (y_min) to mouth
    # (y_max) -- verified 2026-07-31 against masks on both this pipeline's
    # output and profiles_clean/, 25 of 25 discriminating pots -- which is
    # already matplotlib's natural direction. Inverting it drew every pot
    # upside down. The left panel is unaffected: it is in pixel coordinates
    # over imshow, whose origin is top-left.

    title_text = 'profile'
    if show_base_diagnostic:
        try:
            base_idx, slope_deg, width, n_base = base_diagnostic(
                final_x, final_y)
            if n_base >= 2 and np.isfinite(slope_deg):
                fx = np.asarray(final_x)
                fy = np.asarray(final_y)
                ax2.plot(fx[base_idx], fy[base_idx],
                         color='red', linewidth=2.0)
                ax2.text(0.02, 0.02,
                         f'base slope {slope_deg:+.2f}°  n={n_base}',
                         transform=ax2.transAxes,
                         color='red', fontsize=10,
                         fontfamily='monospace',
                         verticalalignment='bottom')
            else:
                ax2.text(0.02, 0.02, 'base slope: n/a',
                         transform=ax2.transAxes,
                         color='red', fontsize=10,
                         fontfamily='monospace',
                         verticalalignment='bottom')
        except Exception as e:
            ax2.text(0.02, 0.02, f'base: error ({e})',
                     transform=ax2.transAxes,
                     color='red', fontsize=8,
                     fontfamily='monospace',
                     verticalalignment='bottom')

    ax2.set_title(title_text, fontsize=11)
    ax2.set_facecolor('white')
    ax2.spines[:].set_visible(False)
    ax2.tick_params(left=False, bottom=False,
                    labelleft=False, labelbottom=False)

    plt.tight_layout()
    fig.savefig(output_path, dpi=150, bbox_inches='tight',
                facecolor='white')
    plt.close(fig)


# ── Profile CSV I/O ─────────────────────────────────────────────────────────

def rotation_only_procrustes(profiles, max_angle_deg=15.0, n_iter=5):
    """Rotation-only Procrustes alignment with constrained angle.

    Computes a mean shape iteratively, then for each profile finds the
    optimal rotation to the mean via SVD. Rotations are clamped to
    ±max_angle_deg and reflections are prevented.

    Args:
        profiles: list of (x, y) arrays, each 250 points
        max_angle_deg: maximum allowed rotation in degrees (default 15)
        n_iter: iterations for mean convergence (default 5)

    Returns:
        list of (x, y) arrays — rotated profiles
    """
    if len(profiles) < 2:
        return profiles

    max_rad = np.radians(max_angle_deg)
    N = len(profiles)
    T = len(profiles[0][0])

    coords = np.zeros((N, 2, T))
    for i, (x, y) in enumerate(profiles):
        coords[i, 0, :] = x - x.mean()
        coords[i, 1, :] = y - y.mean()

    mean_shape = coords.mean(axis=0)

    for _ in range(n_iter):
        aligned = np.zeros_like(coords)
        for i in range(N):
            H = coords[i] @ mean_shape.T
            U, _, Vt = np.linalg.svd(H)
            R = Vt.T @ U.T
            if np.linalg.det(R) < 0:
                Vt[-1, :] *= -1
                R = Vt.T @ U.T
            angle = np.arctan2(R[1, 0], R[0, 0])
            angle = np.clip(angle, -max_rad, max_rad)
            R_clamped = np.array([[np.cos(angle), -np.sin(angle)],
                                  [np.sin(angle),  np.cos(angle)]])
            aligned[i] = R_clamped @ coords[i]
        mean_shape = aligned.mean(axis=0)

    result = []
    for i in range(N):
        result.append((aligned[i, 0, :], aligned[i, 1, :]))
    return result


def save_profile_csv(gpp_no, x, y, output_path):
    """Save a 250-point profile as CSV with gpp_no, x, y, point_order."""
    with open(output_path, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=['gpp_no', 'x', 'y', 'point_order'])
        w.writeheader()
        for i, (xi, yi) in enumerate(zip(x, y)):
            w.writerow({'gpp_no': gpp_no, 'x': f'{xi:.6f}',
                         'y': f'{yi:.6f}', 'point_order': i})
