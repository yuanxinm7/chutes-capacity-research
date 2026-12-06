"""Hand-checkable tests for descriptive rotation summaries (synthetic numbers only)."""

from __future__ import annotations

import math

import pytest

from src.dataset_catalog import empirical_p99
from src.rotation_analysis import (
    convergence_path,
    documented_convergence,
    expected_se_change_pct_for_stable_sd,
    order_statistic_quantile,
    paired_differences,
    real_versus_shifted,
    summarize_draws,
)


def test_order_statistic_quantiles_match_the_approved_p99_rule_with_ties() -> None:
    values = [float(v) for v in range(1, 101)]  # 1..100
    assert order_statistic_quantile(values, 0.05) == 5.0
    assert order_statistic_quantile(values, 0.025) == 3.0
    assert order_statistic_quantile(values, 0.5) == 50.0
    assert order_statistic_quantile(values, 0.95) == 95.0
    assert order_statistic_quantile(values, 0.975) == 98.0
    full = [0.0] * 19_959 + [1.0] * 201
    assert order_statistic_quantile(full, 0.99) == empirical_p99(full) == 0.0
    tied = [3.0] * 20_160
    assert order_statistic_quantile(tied, 0.99) == 3.0


def test_summary_and_two_distinct_percentage_denominators() -> None:
    summary = summarize_draws([1.0, 2.0, 3.0, 4.0])
    assert summary["mean"] == 2.5 and summary["median_midpoint"] == 2.5 and summary["median_order_statistic"] == 2.0
    assert summary["sd"] == pytest.approx(math.sqrt(5 / 3))
    assert summary["mcse_mean"] == pytest.approx(math.sqrt(5 / 3) / 2)
    contrast = real_versus_shifted(120.0, [100.0, 100.0])
    assert contrast["real_minus_mean_shifted"] == 20.0
    assert contrast["reduction_pct_of_real"] == pytest.approx(100 * 20 / 120)
    assert contrast["excess_pct_over_shifted"] == pytest.approx(20.0)
    assert real_versus_shifted(0.0, [0.0, 0.0])["excess_pct_over_shifted"] is None


def test_paired_differences_count_signs() -> None:
    paired = paired_differences([5.0, 3.0, 2.0], [4.0, 3.0, 4.0])
    assert paired["mean"] == pytest.approx(-1 / 3)
    assert (paired["draws_positive"], paired["draws_zero"], paired["draws_negative"]) == (1, 1, 1)
    with pytest.raises(ValueError):
        paired_differences([1.0], [1.0, 2.0])


def test_documented_convergence_rule_and_its_mechanical_se_change() -> None:
    # Alternating values keep mean and SD essentially fixed from 75 to 100 draws.
    values = [10.0 + (1 if i % 2 else -1) for i in range(100)]
    path = convergence_path(values)
    assert [row["n"] for row in path] == [25, 50, 75, 100]
    result = documented_convergence(values)
    assert result["mean_criterion_met"]
    # With an unchanged SD, s/sqrt(n) alone changes by sqrt(100/75)-1 = 15.47%.
    assert expected_se_change_pct_for_stable_sd() == pytest.approx(15.47, abs=0.01)
    assert result["se_change_pct"] == pytest.approx(15.47, abs=0.2)
    assert not result["documented_rule_met"]


def test_documented_convergence_window_for_extension_uses_later_se_denominator() -> None:
    values = [10.0 + (1 if i % 2 else -1) for i in range(200)]
    result = documented_convergence(values, 175, 200)
    # Stable SD: |s/sqrt(200) - s/sqrt(175)| / (s/sqrt(200)) = sqrt(200/175) - 1 = 6.90%.
    assert expected_se_change_pct_for_stable_sd(175, 200) == pytest.approx(6.90, abs=0.01)
    assert result["se_change_pct"] == pytest.approx(6.90, abs=0.1)
    assert result["documented_rule_met"]
    assert documented_convergence(values) == documented_convergence(values[:100])
    with pytest.raises(ValueError):
        documented_convergence(values[:150], 175, 200)
