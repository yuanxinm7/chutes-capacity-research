"""Hand-checkable synthetic tests for the consolidated empirical synthesis calculations."""

from __future__ import annotations

import math

import pytest

from src import empirical_synthesis as es


def test_exact_p99_index_and_zero_minutes_are_included() -> None:
    assert es.p99_index(20_160) == es.P99_INDEX_14D == 19_959
    assert es.p99_index(10_080) == 9_980 and es.p99_index(60_480) == 59_876 and es.p99_index(100) == 99 and es.p99_index(1) == 1
    # 19,958 zero minutes then 202 ones: x_(19959) is the first 1.  Dropping zeros would change it.
    series = [0.0] * 19_958 + [1.0] * 202
    assert es.series_p99(series) == 1.0
    series = [0.0] * 19_959 + [5.0] * 201
    assert es.series_p99(series) == 0.0  # zero-demand minutes count
    assert es.series_p99(list(range(100, 0, -1))) == 99.0  # order independent
    assert es.series_max([0, 3, 2]) == 3.0
    with pytest.raises(ValueError):
        es.series_max([])


def test_busiest_set_is_a_separate_ranking_with_earlier_minute_ties() -> None:
    values = [5, 9, 9, 1] + [0] * 196  # n = 200 -> 2 busiest minutes
    assert es.busiest_minutes(values) == [1, 2]
    assert len(es.busiest_minutes([0] * 20_160)) == 202 and es.busiest_minutes([0] * 20_160)[:2] == [0, 1]
    # p99 (x_198 of 200 ascending = 5) is not the minimum of the busiest set (9)
    assert es.series_p99(values) == 5.0


def test_outcome_summary_both_conventions_differences_and_quantiles() -> None:
    s = es.outcome_summary(120.0, [100.0, 90.0, 110.0, 100.0])
    assert s["mean_randomized"] == 100.0 and s["median_randomized"] == 100.0
    assert s["real_minus_mean_randomized"] == 20.0
    assert s["reduction_pct_of_real"] == pytest.approx(100 * 20 / 120)      # 16.667 % of real
    assert s["excess_pct_over_randomized"] == pytest.approx(20.0)            # 20 % over randomized
    assert s["sd_randomized"] == pytest.approx(math.sqrt(200 / 3))
    assert s["mcse_mean"] == pytest.approx(math.sqrt(200 / 3) / 2)
    assert s["mcse_pct_of_real"] == pytest.approx(100 * math.sqrt(200 / 3) / 2 / 120)
    assert s["p5_randomized"] == 90.0 and s["p95_randomized"] == 110.0
    assert s["draws_at_or_above_real"] == 0 and s["fraction_draws_at_or_above_real"] == 0.0
    vals = [float(v) for v in range(1, 101)]
    q = es.outcome_summary(50.0, vals)
    assert (q["p5_randomized"], q["p95_randomized"], q["median_randomized"]) == (5.0, 95.0, 50.5)
    assert q["draws_at_or_above_real"] == 51 and q["fraction_draws_at_or_above_real"] == 0.51


def test_negative_zero_and_near_zero_contrasts_and_denominators() -> None:
    neg = es.outcome_summary(90.0, [100.0, 100.0])
    assert neg["reduction_pct_of_real"] == pytest.approx(-100 / 9) and neg["excess_pct_over_randomized"] == pytest.approx(-10.0)
    assert neg["fraction_draws_at_or_above_real"] == 1.0
    zero = es.outcome_summary(100.0, [100.0, 100.0])
    assert zero["reduction_pct_of_real"] == 0.0 and zero["excess_pct_over_randomized"] == 0.0 and zero["sd_randomized"] == 0.0
    assert zero["draws_at_or_above_real"] == 2  # ties count as at-or-above
    real_zero = es.outcome_summary(0.0, [0.0, 1.0])
    assert real_zero["reduction_pct_of_real"] is None and real_zero["mcse_pct_of_real"] is None
    assert real_zero["excess_pct_over_randomized"] == pytest.approx(-100.0)
    assert es.outcome_summary(0.0, [0.0, 0.0])["excess_pct_over_randomized"] is None
    near = es.outcome_summary(1e-9, [1e-9, 1e-9 + 1e-21])
    assert abs(near["reduction_pct_of_real"]) < 1e-9
    with pytest.raises(ValueError):
        es.outcome_summary(1.0, [1.0])


def test_paired_contrast_alignment_pp_and_relative_definitions() -> None:
    ids = [0, 1, 2, 3]
    a, b = [90.0, 95.0, 100.0, 95.0], [100.0, 100.0, 100.0, 100.0]
    p = es.paired_contrast(ids, a, ids, b, real_scale=120.0)
    assert p["mean_difference"] == -5.0 and (p["draws_positive"], p["draws_zero"], p["draws_negative"]) == (0, 1, 3)
    assert p["sd_difference"] == pytest.approx(math.sqrt(50 / 3)) and p["mcse_difference"] == pytest.approx(math.sqrt(50 / 3) / 2)
    assert p["mean_difference_pct_of_real"] == pytest.approx(-100 * 5 / 120)
    # reductions: A = (120-95)/120 = 20.833 %, B = (120-100)/120 = 16.667 % -> +4.167 pp
    ra, rb = es.reduction_pct_of_real(120, 95), es.reduction_pct_of_real(120, 100)
    assert p["reduction_difference_pp"] == pytest.approx(ra - rb) == pytest.approx(25 / 6)
    # excesses: A = 25/95 = 26.316 %, B = 20 % -> +6.316 pp (different denominators)
    assert p["excess_difference_pp"] == pytest.approx(100 * 25 / 95 - 20.0)
    assert es.percentage_point_difference(ra, rb) == pytest.approx(25 / 6)
    assert es.relative_change_pct(ra, rb) == pytest.approx(25.0)  # 4.167 pp is a 25 % relative change
    assert es.relative_change_pct(1.0, 0.0) is None
    with pytest.raises(ValueError):
        es.paired_contrast([0, 1, 2, 3], a, [1, 0, 2, 3], b, 120.0)  # misaligned draw identities
    with pytest.raises(ValueError):
        es.paired_contrast([0, 0, 1, 2], a, [0, 0, 1, 2], b, 120.0)  # duplicates
    zero_scale = es.paired_contrast(ids, a, ids, b, 0.0)
    assert zero_scale["mean_difference_pct_of_real"] is None and zero_scale["reduction_difference_pp"] is None


def test_attenuation_absolute_pp_and_relative() -> None:
    # real 141.6; unrestricted mean 100 (excess 41.6 %); constrained mean 126.7 (excess ~11.76 %)
    att = es.attenuation(141.6, 100.0, 126.7)
    assert att["absolute_mean_randomized_difference"] == pytest.approx(26.7)
    assert att["excess_unrestricted_pct"] == pytest.approx(41.6)
    assert att["excess_constrained_pct"] == pytest.approx(100 * 14.9 / 126.7)
    assert att["excess_attenuation_pp"] == pytest.approx(41.6 - 100 * 14.9 / 126.7)
    assert att["excess_relative_attenuation_pct"] == pytest.approx(100 * (41.6 - 100 * 14.9 / 126.7) / 41.6)
    assert att["reduction_attenuation_pp"] == pytest.approx(100 * 26.7 / 141.6)
    # a constrained counterfactual can give a LARGER contrast (round-2 W1): negative attenuation
    w1 = es.attenuation(110.0, 101.0, 98.0)
    assert w1["excess_attenuation_pp"] < 0 and w1["reduction_attenuation_pp"] < 0 and w1["excess_relative_attenuation_pct"] < 0
    flat = es.attenuation(100.0, 100.0, 90.0)
    assert flat["excess_relative_attenuation_pct"] is None  # unrestricted contrast exactly zero


def test_convergence_row_and_prospective_recommendation() -> None:
    stable = [100.0 + (0.1 if i % 2 else -0.1) for i in range(100)]
    row = es.convergence_row(stable, 100.0)
    assert row["status"] == "met" and row["recommended_total_draws"] is None and row["draws"] == 100
    assert row["mcse_pct_of_scale"] == pytest.approx(100 * row["mcse"] / 100.0)
    noisy = [100.0 + (2.0 if i % 2 else -2.0) for i in range(100)]
    bad = es.convergence_row(noisy, 100.0)
    # MCSE ~ 2.01/10 = 0.201 > 0.2 limit -> precision fails; n * (mcse/limit)^2 rounded up to 25s
    assert not bad["precision_met"] and bad["stability_met"]
    assert bad["recommended_total_draws"] == 125
    zero = es.convergence_row([0.0] * 100, 0.0)
    assert zero["status"] == "degenerate_zero" and zero["mcse_pct_of_scale"] is None
    undefined = es.convergence_row([0.0] * 99 + [1.0], 0.0)
    assert undefined["status"] == "undefined_scale"
    with pytest.raises(ValueError):
        es.convergence_row(stable[:99], 100.0)


def test_outcome_classes_and_label_uniqueness() -> None:
    assert es.outcome_class("input_tokens_p99", False) == "input_p99"
    assert es.outcome_class("missing_token_request_count_p99", False) == "missing_token_p99"
    assert es.outcome_class("offered_request_count_p99", False) == "offered_request_p99"
    assert es.outcome_class("request_count_max", False) == "max_outcome"
    assert es.outcome_class("output_tokens_p99", True) == "paired_p99_contrast"
    assert es.outcome_class("output_tokens_max", True) == "paired_max_contrast"
    rows = [{"window": "R3", "scenario": "whole_day", "measure": "input_tokens", "statistic": "p99"},
            {"window": "R4", "scenario": "whole_day", "measure": "input_tokens", "statistic": "p99"}]
    es.check_unique_labels(rows)
    with pytest.raises(ValueError):
        es.check_unique_labels(rows + [dict(rows[0])])


def _daily(top1, accounts=(100, 101, 99, 100)):
    return [{"day": f"d{i}", "offered_accounts": accounts[i], "c131_it_tokens": 10 + i, "top1_share_c131_it": top1[i],
             "jointly_missing_rate": 0.01, "effective_accounts_c131_it": 1 / top1[i] ** 2 * 0.5, "effective_accounts_offered": 10,
             "offered_requests": 100} for i in range(4)]


def test_rule_margins_and_gradual_drift_not_flagged() -> None:
    rule = {"daily_ratio_bounds": (0.5, 2.0), "half_account_ratio_bounds": (0.67, 1.5), "daily_top1_share_change": 0.25,
            "hourly_step_ratio_bounds": (0.5, 2.0), "daily_missing_rate_change": 0.10, "max_zero_offered_run_minutes": 60}
    # A 50 % relative rise of the top share (0.04 -> 0.06) is a 0.02 absolute step: far below 0.25.
    m = es.rule_margins(_daily([0.04, 0.04, 0.06, 0.06]), 1.0, [0.9, 1.1], 0, rule)
    top = m["daily_top1_primary_it_share"]
    assert top["largest_abs_change"] == pytest.approx(0.02) and top["fraction_of_limit"] == pytest.approx(0.08) and not top["triggered"]
    assert not any(v["triggered"] for v in m.values())
    assert m["daily_distinct_offered_accounts"]["max_ratio"] == pytest.approx(100 / 99)
    d = es.drift_summary(_daily([0.04, 0.04, 0.06, 0.06]), 2)
    assert d["top1_share_c131_it"]["after_over_before"] == pytest.approx(1.5)
    assert d["effective_accounts_c131_it"]["after_over_before"] == pytest.approx((0.04 / 0.06) ** 2)
    assert es.hhi_floor_from_top1(0.05) == pytest.approx(400.0)
    assert es.rule_margins(_daily([0.04, 0.4, 0.4, 0.4]), 1.0, [0.9, 1.1], 61, rule)["zero_offered_run"]["triggered"]


def test_busiest_missingness_and_overlap() -> None:
    offered = [10.0] * 199 + [100.0]
    missing = [1.0] * 199 + [50.0]
    tokens = [5.0] * 198 + [9.0, 1.0]  # busiest-token minutes differ from busiest-offered minutes
    by_offered = es.busiest_missing(offered, missing, offered)
    assert by_offered["busiest_minutes"] == 2
    # busiest offered minutes: 199 (100) and 0 (first tie at 10)
    assert by_offered["inside_rate"] == pytest.approx(51 / 110) and by_offered["outside_rate"] == pytest.approx(198 / 1980)
    by_tokens = es.busiest_missing(offered, missing, tokens)
    assert by_tokens["inside_rate"] == pytest.approx(2 / 20)
    assert es.busiest_overlap(offered, tokens) == 1  # minute 0 is in both
    with pytest.raises(ValueError):
        es.busiest_missing(offered, missing[:-1], offered)
