"""Synthetic tests for the Step 10B joint-workload capacity statistics (src/joint_capacity.py)."""

from __future__ import annotations

import math

import numpy as np
import pytest

from src import b3_convergence as conv
from src import joint_capacity as jc
from src.empirical_synthesis import p99_index, series_p99


def test_exact_exceedance_ranks():
    assert jc.exceedance_rank(20160, 1) == 20140
    assert jc.exceedance_rank(20160, 10) == 19959 == p99_index(20160)
    assert jc.exceedance_rank(20160, 50) == 19153
    assert jc.exceedance_rank(60480, 1) == 60420
    assert jc.exceedance_rank(60480, 10) == 59876
    assert jc.exceedance_rank(60480, 50) == 57457
    for n in (20160, 60480, 10080, 1000, 999, 7):
        for pm in (1, 10, 50):
            k = jc.exceedance_rank(n, pm)
            allowed = n - k                       # minutes that may lie strictly above x_(k)
            assert allowed < pm * n / 1000        # strict criterion satisfied
            assert allowed + 1 >= pm * n / 1000   # one more would violate it
    with pytest.raises(ValueError):
        jc.exceedance_rank(0, 10)


def test_capacity_is_smallest_level_meeting_strict_criterion():
    rng = np.random.default_rng(3)
    for n in (20160, 1000, 60480):
        x = rng.integers(0, 50, n).astype(float)   # many ties
        for pm in (1, 10, 50):
            cap = jc.capacity(x, pm)
            assert jc.exceedances(x, cap) < pm * n / 1000
            below = x[x < cap]
            if below.size:
                assert jc.exceedances(x, below.max()) >= pm * n / 1000
            assert cap == np.sort(x)[jc.exceedance_rank(n, pm) - 1]


def test_one_percent_equals_existing_p99_definition():
    rng = np.random.default_rng(5)
    x = rng.lognormal(10, 2, 20160)
    assert jc.capacity(x, 10) == series_p99(x.tolist())


def test_zero_demand_minutes_count_in_n():
    x = np.zeros(20160)
    x[-150:] = 7.0                                   # 150 busy minutes, 20,010 zeros
    assert jc.capacity(x, 10) == 0.0                 # 150 > 0 exceedances, < 201.6 allowed
    assert jc.capacity(x, 1) == 7.0                  # 0.1 % allows only 20
    dropped = x[x > 0]
    assert jc.capacity(dropped, 10) == 7.0           # dropping zeros would change the answer
    assert jc.capacity(np.zeros(100), 50) == 0.0


def test_equality_at_threshold_is_not_exceedance():
    n = 20160
    x = np.ones(n)
    x[:201] = 5.0                                    # exactly the 201 permitted minutes above 1
    assert jc.capacity(x, 10) == 1.0
    assert jc.exceedances(x, 1.0) == 201
    x[201] = 5.0                                     # 202 above 1 violates; capacity moves to 5
    assert jc.capacity(x, 10) == 5.0
    assert jc.exceedances(x, 5.0) == 0


def test_joint_differs_from_combined_marginals():
    n = 1000
    i = np.zeros(n)
    o = np.zeros(n)
    i[:20] = 100.0                                   # input peaks in minutes 0-19
    o[20:40] = 10.0                                  # output peaks in different minutes
    joint = jc.capacity(jc.joint_index(i, o, 0.0, 10.0), 10)
    marginal_sum = jc.capacity(i, 10) + 10.0 * jc.capacity(o, 10)
    assert joint == 100.0 and marginal_sum == 200.0  # asynchronous peaks: joint < sum of marginals
    o2 = np.zeros(n)
    o2[:20] = 10.0                                   # synchronous peaks: joint equals the sum
    assert jc.capacity(jc.joint_index(i, o2, 0.0, 10.0), 10) == 200.0
    caps = jc.capacities(i, o)
    assert caps[("c0_r10", "1%")] == 100.0 and caps[("input_only", "1%")] == 100.0


def test_effective_weights_and_common_scaling_equivalence():
    eff = sorted(jc.effective_weight(c, r) for c, r in jc.GRID)
    assert eff == [3, 6, 10, 20, 30, 60]
    rng = np.random.default_rng(11)
    i = rng.integers(0, 10**7, 20160).astype(float)
    o = rng.integers(0, 10**6, 20160).astype(float)
    for r in jc.OUTPUT_WEIGHTS:
        half = jc.joint_index(i, o, 0.5, r)
        full = jc.joint_index(i, o, 0.0, 2 * r)
        assert np.array_equal(2 * half, full)        # exact: scaling by a power of two
        for pm in (1, 10, 50):
            assert 2 * jc.capacity(half, pm) == jc.capacity(full, pm)
    real, draws = 120.0, np.array([100.0, 90.0, 110.0])
    for k in (0.5, 3.0, 1e6):                        # relative contrasts are scale-free
        assert jc.reduction_pct_of_real(k * real, (k * draws).mean()) == pytest.approx(jc.reduction_pct_of_real(real, draws.mean()))


def test_relative_denominators_and_negative_contrasts():
    assert jc.reduction_pct_of_real(100.0, 80.0) == pytest.approx(20.0)
    assert jc.excess_pct_over_randomized(100.0, 80.0) == pytest.approx(25.0)
    assert jc.reduction_pct_of_real(100.0, 104.0) == pytest.approx(-4.0)      # randomized above real
    assert jc.excess_pct_over_randomized(100.0, 104.0) == pytest.approx(-100 * 4 / 104)
    assert jc.reduction_pct_of_real(0.0, 1.0) is None and jc.excess_pct_over_randomized(1.0, 0.0) is None


def test_monte_carlo_precision_criterion():
    vals = [100.0 + (k % 2) for k in range(100)]                             # sd ~0.5025
    assert jc.mcse(vals) == pytest.approx(np.std(vals, ddof=1) / 10)
    ev = conv.evaluate(vals, 100.0)
    assert ev.precision_met and ev.stability_met                              # 0.05 <= 0.2
    noisy = [100.0 + 30 * ((-1) ** k) for k in range(100)]                    # mcse ~3.0 > 0.2
    ev2 = conv.evaluate(noisy, 100.0)
    assert not ev2.precision_met and conv.required_draws(ev2) > 100
    contrast = [-0.5 + 0.01 * ((-1) ** k) for k in range(100)]               # negative paired contrast, real scale
    assert conv.evaluate(contrast, 100.0).met
    assert math.isinf(jc.mcse([1.0]))


def test_replica_equivalents_dimensional_algebra():
    # Q in workload units per minute, S in units per second per replica
    assert jc.replica_equivalents(600.0, 5.0) == pytest.approx(2.0)
    # difference of replica equivalents equals the capacity contrast divided by 60 S
    q_real, q_rand, s = 1.2e6, 1.0e6, 1234.0
    diff = jc.replica_equivalents(q_real, s) - jc.replica_equivalents(q_rand, s)
    assert diff == pytest.approx((q_real - q_rand) / (60 * s))
    assert diff / jc.replica_equivalents(q_real, s) == pytest.approx(jc.reduction_pct_of_real(q_real, q_rand) / 100)
    with pytest.raises(ValueError):
        jc.replica_equivalents(1.0, 0.0)


def test_input_validation():
    with pytest.raises(ValueError):
        jc.joint_index(np.ones(3), np.ones(4), 0, 3)
    with pytest.raises(ValueError):
        jc.capacity(np.array([1.0, np.nan]), 10)
    with pytest.raises(ValueError):
        jc.effective_weight(1.0, 3)


def test_integer_replicas_exact_multiples_and_ceiling():
    assert jc.integer_replicas(360_000.0, 6000.0) == 1          # exactly 60 * 6000
    assert jc.integer_replicas(360_001.0, 6000.0) == 2
    assert jc.integer_replicas(0.0, 6000.0) == 0
    assert jc.integer_replicas(1.0, 3000.0) == 1
    assert jc.integer_replicas(76_458_599.0, 6000.0) == math.ceil(76_458_599 / 360_000)
    assert jc.integer_replicas(1.5, 0.5) == 1                     # non-integral path: 1.5 / 30
    with pytest.raises(ValueError):
        jc.integer_replicas(1.0, 0.0)


def test_replica_contrast_integer_mean_fractional_and_signed_dollars():
    s, k = 6000.0, 399_315.84
    per = 60 * s
    draws = [per * 9.5, per * 10.2, per * 9.9, per * 10.0]   # integer fleets 10, 11, 10, 10 -> mean 10.25
    out = jc.replica_contrast(per * 10.4, draws, s, k)
    assert out["real_integer"] == 11 and out["mean_randomized_integer"] == pytest.approx(10.25)
    assert out["incremental_integer"] == pytest.approx(0.75)
    assert out["incremental_continuous"] == pytest.approx(10.4 - (9.5 + 10.2 + 9.9 + 10.0) / 4)
    assert out["incremental_annual_dollars_integer"] == pytest.approx(0.75 * k)
    assert out["incremental_gpus_integer"] == pytest.approx(6.0)
    neg = jc.replica_contrast(per * 9.0, draws, s, k)         # real below randomized: negative dollars kept
    assert neg["incremental_integer"] < 0 and neg["incremental_annual_dollars_integer"] < 0


def test_lower_throughput_scales_continuous_contrast_and_price_scales_dollars():
    draws = [1.0e7, 1.1e7, 0.9e7]
    a = jc.replica_contrast(1.2e7, draws, 3000.0, 1.0)
    b = jc.replica_contrast(1.2e7, draws, 6000.0, 1.0)
    assert a["incremental_continuous"] == pytest.approx(2 * b["incremental_continuous"])
    c = jc.replica_contrast(1.2e7, draws, 6000.0, 2.0)
    assert c["incremental_annual_dollars_continuous"] == pytest.approx(2 * b["incremental_annual_dollars_continuous"])


def test_modeled_utilization_definitions_zeros_and_capping():
    x = np.array([0.0, 0.0, 2.0, 4.0, 10.0])
    u = jc.modeled_utilization(x, 4.0)
    assert u["offered"] == pytest.approx(16 / 5 / 4)                    # zeros count in the mean
    assert u["capped"] == pytest.approx((0 + 0 + 2 + 4 + 4) / 5 / 4)      # demand above Q truncated, no carryover
    assert u["capped"] <= u["offered"]
    with pytest.raises(ValueError):
        jc.modeled_utilization(x, 0.0)


def test_modeled_utilization_scale_free_and_uses_own_capacity():
    rng = np.random.default_rng(9)
    w = rng.integers(0, 10**6, 20160).astype(float)
    q = jc.capacity(w, 10)
    a = jc.modeled_utilization(w, q)
    b = jc.modeled_utilization(7.5 * w, jc.capacity(7.5 * w, 10))      # throughput-independent under linear scaling
    assert a["offered"] == pytest.approx(b["offered"]) and a["capped"] == pytest.approx(b["capped"])
    assert 0 < a["capped"] <= a["offered"] <= 1 or a["offered"] > 1
    rolled = np.roll(w, 1440)                                         # a rotation conserves mean(W) and here Q
    assert jc.modeled_utilization(rolled, jc.capacity(rolled, 10)) == pytest.approx(a)
