"""Synthetic tests for the Step 10C account-size helpers (src/account_size.py)."""

from __future__ import annotations

import math

import numpy as np
import pytest

from src import account_size as asz
from src import dataset_catalog as catalog
from src import expanded_rotation as er
from src import joint_capacity as jc
from src import mechanism_diagnostics as md


def test_large_count_and_split_tie_break():
    assert asz.large_count(100) == 1 and asz.large_count(101) == 2 and asz.large_count(63883) == 639
    ids = ["b", "a", "c", "d"]
    assert asz.size_split(ids, [5.0, 5.0, 1.0, 9.0]) == ["d"]           # ceil(0.04) = 1
    ids2 = [f"u{i:03d}" for i in range(150)]
    tot = [1.0] * 150
    assert asz.size_split(ids2, tot) == ["u000", "u001"]                  # all tied: ascending user_id
    with pytest.raises(ValueError):
        asz.size_split(["a", "a"], [1.0, 2.0])


def test_offsets_reproduce_existing_streams():
    order = tuple(f"acct{i:04d}" for i in range(500))
    for seed, draw in ((42, 0), (5301, 17), (5401, 99)):
        mine = asz.whole_day_offsets(order, seed, draw)
        ref = [o.whole_day_offset_minutes for o in catalog.make_account_rotation_offsets(order, master_seed=seed, draw_index=draw)]
        assert mine.tolist() == ref
        rng_ref = er.random.Random(catalog._derived_seed(seed, draw, "whole_day"))
        assert mine.tolist() == [rng_ref.randrange(14) * 1440 for _ in order]


def _brute(minute, account, w, offsets, n):
    out = np.zeros(n)
    for m, a, x in zip(minute, account, w):
        out[(m + (0 if offsets is None else offsets[a])) % n] += x
    return out


def test_rotate_sum_matches_bruteforce_and_subgroups_add_up():
    rng = np.random.default_rng(1)
    n, accts, rows = 20160, 40, 3000
    minute = rng.integers(0, n, rows)
    account = rng.integers(0, accts, rows)
    w = rng.integers(1, 1000, rows).astype(float)
    off = rng.integers(0, 14, accts) * 1440
    full = asz.rotate_sum(minute, account, w, off, n)
    assert np.array_equal(full, _brute(minute, account, w, off, n))
    large = account < 3
    parts = asz.rotate_sum(minute[large], account[large], w[large], off, n) + asz.rotate_sum(minute[~large], account[~large], w[~large], off, n)
    assert np.array_equal(parts, full)                         # exact: integer-valued float sums
    assert full.sum() == w.sum()                               # conservation
    assert np.array_equal(asz.rotate_sum(minute, account, w, None, n), _brute(minute, account, w, None, n))


def test_single_account_rotation_preserves_its_capacity():
    rng = np.random.default_rng(2)
    n = 20160
    minute = np.arange(n)
    w = rng.integers(0, 100, n).astype(float)
    real = jc.capacity(asz.rotate_sum(minute, np.zeros(n, int), w, None, n), 10)
    for k in range(14):
        rot = asz.rotate_sum(minute, np.zeros(n, int), w, np.array([k * 1440]), n)
        assert jc.capacity(rot, 10) == real                    # circular shift leaves the order statistic unchanged


def test_account_statistics_and_synchrony_match_dense_reference():
    rng = np.random.default_rng(3)
    n, accts = 20160, 5
    dense = rng.integers(0, 3, (accts, n)).astype(float) * rng.integers(0, 50, (accts, n))
    sum_w, sum_w2 = dense.sum(1), (dense ** 2).sum(1)
    active = (dense > 0).sum(1)
    daily = dense.reshape(accts, 14, 1440).sum(2)
    st = asz.account_statistics(sum_w, sum_w2, active, daily, n)
    assert np.allclose(st["var"], dense.var(1))
    assert np.allclose(st["daily_cv"], daily.std(1) / daily.mean(1))
    assert np.allclose(st["active_fraction"], active / n)
    agg = dense.sum(0)
    sy = asz.synchrony(agg, st["var"], st["sd"])
    ref = md.synchrony(md.pvar(agg.tolist()), [md.pvar(r.tolist()) for r in dense])
    assert sy["net_covariance_share"] == pytest.approx(ref["net_covariance_share"])
    zero = asz.account_statistics(np.array([0.0]), np.array([0.0]), np.array([0]), np.zeros((1, 14)), n)
    assert math.isnan(zero["daily_cv"][0])                     # zero-total account: CV undefined, excluded


def test_concentration_reduction_differences_and_points_convergence():
    c = asz.concentration(np.array([6.0, 2.0, 2.0]))
    assert c["largest_share"] == pytest.approx(0.6) and c["effective_accounts"] == pytest.approx(1 / (0.36 + 0.04 + 0.04))
    d = asz.reduction_differences(100.0, np.array([90.0, 80.0]), 50.0, np.array([49.0, 48.0]))
    assert d.tolist() == pytest.approx([10 - 2, 20 - 4])
    assert asz.points_convergence([3.0 + 0.1 * ((-1) ** k) for k in range(100)])["met"]
    assert not asz.points_convergence([3.0 + 5 * ((-1) ** k) for k in range(100)])["precision_met"]
