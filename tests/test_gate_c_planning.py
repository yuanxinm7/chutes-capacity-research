"""Tests for Step 6 Gate C planning (synthetic footer metadata; no network)."""

from __future__ import annotations

import math
from datetime import datetime, timedelta

import pytest

from src import blockwise_extraction as bx
from src import gate_c_planning as gc
from src import round_discovery as rd

T0 = datetime(1970, 6, 1)
D = timedelta(days=1)
SIZES = {name: 100 + i for i, name in enumerate(bx.SOURCE_COLUMNS)}
SIZE_12 = sum(SIZES.values())


def daily_groups(start, days, rnd, *, shard=0, first_index=0, gap=timedelta(seconds=1)):
    return [rd.RowGroup(shard, first_index + i, 1000, start + i * D, start + (i + 1) * D - gap, rnd, rnd, 0, dict(SIZES))
            for i in range(days)]


def window(start_day=10):
    start = T0 + start_day * D
    return start, start + 14 * D


def test_window_contained_in_pure_segment_with_exact_projection():
    groups = daily_groups(T0, 40, 3)
    start, end = window()
    result = gc.verify_window(groups, 3, start, end)
    assert result["status"] == "contained"
    assert result["mixed_or_other_round_row_groups"] == []
    projection = result["projection_12_fields"]
    assert projection["row_group_count"] == 14
    assert projection["exact_compressed_bytes_total"] == 14 * SIZE_12
    assert result["containing_pure_segment"]["margin_after_window_end_seconds"] > 0


def test_window_with_mixed_row_group_is_not_established():
    groups = daily_groups(T0, 40, 3)
    mixed = groups[15]
    groups[15] = rd.RowGroup(mixed.shard, mixed.index, mixed.num_rows, mixed.started_at_min, mixed.started_at_max, 3, 4, 0, dict(SIZES))
    start, end = window()
    result = gc.verify_window(groups, 3, start, end)
    assert result["status"] == "not_established"
    assert result["mixed_or_other_round_row_groups"] == [groups[15].key]


def test_window_beyond_round_end_or_wrong_length_is_rejected():
    groups = daily_groups(T0, 20, 3) + daily_groups(T0 + 20 * D, 20, 4, first_index=20)
    start, end = window(10)  # [day 10, day 24) crosses into round 4
    assert gc.verify_window(groups, 3, start, end)["status"] == "not_established"
    assert gc.verify_window(groups, 3, start, start + 7 * D)["status"] == "not_14_days"


def test_window_with_large_gap_requires_review():
    groups = daily_groups(T0, 40, 3, gap=timedelta(hours=2))
    start, end = window()
    result = gc.verify_window(groups, 3, start, end)
    assert result["status"] == "not_established"
    assert result["gaps_over_review_threshold"]


def _synthetic_plan(first_week_rows=500, total_rows=10_000):
    groups = daily_groups(T0, 40, 3)
    start, end = window()
    records = bx.row_group_records_from_footer(0, [gc._footer_summary(rg) for rg in groups[9:25]])
    shard_files = [{"shard": 0, "path": "x", "file_size": 1, "lfs_sha256": "0", "num_rows": 40_000, "num_row_groups": 40, "footer_bytes": 1}]
    limits = {k: v for k, v in gc.LIMITS_TEMPLATE.items() if k != "cumulative_http_hard_ratio_to_projection"}
    plan = bx.build_acquisition_plan(
        plan_id="t", dataset_repository="r", dataset_revision="v", chute_id="c", model_name="m", rehash_round=3,
        window_start=start, window_end=end, block_length=gc.BLOCK_LENGTH, shard_files=shard_files, row_groups=records,
        estimation=gc.estimation_basis(first_week_rows, total_rows), limits=limits | {"cumulative_http_hard_bytes": 1})
    return plan


def test_two_seven_day_blocks_and_estimates_are_labelled():
    plan = _synthetic_plan()
    assert [b["block_id"] for b in plan["blocks"]] == ["b1", "b2"]
    assert plan["reconciliation"]["single_pass_projected_compressed_bytes"] == 14 * SIZE_12
    estimates = gc.acquisition_estimates(plan, 500)
    assert estimates["EXACT_first_week_candidate_rows_gate_b"] == 500
    assert estimates["ESTIMATE_second_week_candidate_rows_point"] == 500  # equal all-chute rows per week
    assert estimates["ESTIMATE_second_week_candidate_rows_range"] == [250, 1000]
    block = estimates["blocks"][0]
    assert block["LIMIT_hard_bytes"] == math.ceil(block["EXACT_projected_compressed_bytes_12_fields"] * 1.5)
    assert gc.estimation_basis(500, 10_000)["selected_model_share_high"] == pytest.approx(0.1)


def test_combined_budget_includes_rereads_overhead_and_ceilings():
    plans = [_synthetic_plan(), _synthetic_plan()]
    budget = gc.combined_budget(plans)
    projected = sum(p["reconciliation"]["block_total_projected_compressed_bytes"] for p in plans)
    footer = 4 * gc.FOOTER_ALLOWANCE_PER_SHARD
    assert budget["EXACT_block_total_projected_bytes_including_rereads"] == projected
    assert budget["PROPOSED_combined_cumulative_hard_cap"] == math.ceil(projected * 1.35) + footer + gc.METADATA_OVERHEAD_ALLOWANCE
    assert budget["projected_within_ceiling"] and budget["http_within_ceiling"]


def _conditions(**overrides):
    base = dict(
        locked={str(n): {"chute_id": gc.CANDIDATES[n]["chute_id"]} for n in (3, 4)},
        windows={"3": {"status": "contained"}, "4": {"status": "contained"}},
        budget={"projected_within_ceiling": True, "http_within_ceiling": True},
        service_type={"3": {"eligible_verified": True}, "4": {"eligible_verified": True}},
        tests_passed=True, plans_locked=True)
    base.update(overrides)
    return gc.section_14_conditions(**base)


def test_section_14_requires_every_condition():
    assert _conditions()["acquisition_authorized"]
    blocked = _conditions(service_type={"3": {"eligible_verified": True}, "4": {"eligible_verified": False}})
    assert not blocked["acquisition_authorized"]
    assert blocked["failing"] == ["both_candidates_verified_text_generation"]
    assert not _conditions(windows={"3": {"status": "contained"}, "4": {"status": "not_established"}})["acquisition_authorized"]
    assert not _conditions(budget={"projected_within_ceiling": False, "http_within_ceiling": True})["acquisition_authorized"]
    assert not _conditions(tests_passed=False)["acquisition_authorized"]


def test_recorded_tee_evidence_does_not_verify_round_4():
    assert gc.SERVICE_TYPE_EVIDENCE["3"]["eligible_verified"] is True
    assert gc.SERVICE_TYPE_EVIDENCE["4"]["eligible_verified"] is False
    assert gc.SERVICE_TYPE_EVIDENCE["4"]["missing"]


def test_trend_summary():
    trend = gc.trend_summary([1, 2, 3, 4])
    assert trend["ols_slope_per_step"] == pytest.approx(1.0)
    assert trend["last_to_first_ratio"] == 4
    assert trend["second_half_to_first_half_mean_ratio"] == pytest.approx(3.5 / 1.5)
