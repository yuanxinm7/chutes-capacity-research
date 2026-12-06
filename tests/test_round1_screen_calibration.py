"""Hand-checkable tests for the screening metrics used in the round-1 calibration."""

from datetime import datetime, timedelta

import pytest

from scripts.calibrate_round1_screen import classify, concentration, hourly_diagnostics


def test_concentration_hand_checkable():
    m = concentration([50, 30, 20])
    assert m["valid_account_requests"] == 100 and m["distinct_valid_accounts"] == 3
    assert m["largest_account_share"] == 0.5 and m["top10_share"] == 1.0  # fewer than ten accounts: all used
    assert m["hhi"] == pytest.approx(0.25 + 0.09 + 0.04)
    assert m["effective_accounts"] == pytest.approx(1 / 0.38)


def _metrics(**over):
    base = dict(distinct_valid_accounts=12_000, largest_account_share=0.10, top10_share=0.40,
                median_daily_active_accounts=2_500, all_seven_days_have_valid_rows=True, invalid_account_share=0.0)
    base.update(over)
    return base


def test_primary_is_not_also_counted_as_secondary():
    c = classify(_metrics())
    assert c["status"] == "primary" and c["secondary"]["qualified"]


def test_near_threshold_definition():
    assert classify(_metrics(distinct_valid_accounts=9_000))["primary"]["near_threshold"]
    assert not classify(_metrics(distinct_valid_accounts=8_999))["primary"]["near_threshold"]
    assert classify(_metrics(largest_account_share=0.22))["primary"]["near_threshold"]
    assert not classify(_metrics(largest_account_share=0.2201))["primary"]["near_threshold"]
    two = classify(_metrics(distinct_valid_accounts=9_500, top10_share=0.51))
    assert not two["primary"]["near_threshold"]  # fails two criteria
    uncovered = classify(_metrics(all_seven_days_have_valid_rows=False))
    assert uncovered["status"] == "not_qualified" and not uncovered["primary"]["near_threshold"]


def test_validity_flag_is_separate_from_status():
    c = classify(_metrics(invalid_account_share=0.02))
    assert c["status"] == "primary" and c["account_validity_uncertain"]


def test_hourly_diagnostics_medians_ties_and_undefined_ratio():
    hours = [datetime(1970, 1, 1) + timedelta(hours=i) for i in range(168)]
    accounts = [0] * 100 + [2] * 68
    requests = [0] * 100 + [5] * 68
    d = hourly_diagnostics(requests, accounts, hours)
    assert d["median_hourly_active_accounts_midpoint"] == 0 and d["zero_activity_hours"] == 100
    assert d["max_to_median_hourly_active_accounts"] == "undefined (median zero)"
    assert d["share_of_requests_in_busiest_24_individual_hours"] == pytest.approx(24 * 5 / (68 * 5))
    even = hourly_diagnostics([1] * 168, [1] * 84 + [3] * 84, hours)
    assert even["median_hourly_active_accounts_midpoint"] == 2 and even["median_hourly_active_accounts_order_statistic"] == 1
