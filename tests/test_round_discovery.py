"""Synthetic tests for footer-only round-boundary and window rules (no I/O)."""

from datetime import datetime, timedelta
import json
from pathlib import Path

import pytest

from src import round_discovery as rd

T0 = datetime(1970, 1, 1)
H = timedelta(hours=1)
D = timedelta(days=1)
SIZES = {"user_id": 40, "chute_id": 30, "rehash_round": 2, "started_at": 50, "it": 999}


def rg(index, start, end, rmin, rmax=None, *, shard=0, nulls=0, rows=10, sizes=None):
    return rd.RowGroup(shard, index, rows, start, end, rmin, rmin if rmax is None else rmax, nulls, dict(sizes or SIZES))


def hourly(start, hours, rnd, *, shard=0, first_index=0, step=H, length=H - timedelta(seconds=1)):
    """Consecutive pure row groups, one per `step`, each spanning `length`."""
    return [rg(first_index + i, start + i * step, start + i * step + length, rnd, shard=shard) for i in range(hours)]


def daily(start, days, rnd, *, first_index=0, shard=0):
    return [rg(first_index + i, start + i * D, start + (i + 1) * D - timedelta(seconds=1), rnd, shard=shard) for i in range(days)]


# --- anomalies -------------------------------------------------------------

def test_pure_rounds_have_no_anomalies_and_one_segment():
    groups = daily(T0, 3, 2)
    assert rd.find_anomalies(groups) == []
    segments = rd.established_segments(groups, 2)
    assert len(segments) == 1 and segments[0].row_group_count == 3


@pytest.mark.parametrize(
    "groups, kind",
    [
        ([rg(0, T0, T0 + H, None, None)], "missing_statistics"),
        ([rd.RowGroup(0, 0, 10, T0, T0 + H, 2, 2, None, SIZES)], "missing_statistics"),
        ([rg(0, T0, T0 + H, 2, nulls=3)], "null_round_values"),
        ([rg(0, T0, T0 + H, 3), rg(1, T0 + 2 * H, T0 + 3 * H, 2)], "round_decrease"),
        ([rg(0, T0, T0 + H, 2), rg(1, T0 + 2 * H, T0 + 3 * H, 4)], "round_skip"),
        ([rg(0, T0, T0 + H, 2, 4)], "round_skip"),
        ([rg(0, T0, T0 + 2 * H, 2), rg(1, T0 + H, T0 + 3 * H, 2)], "overlap"),
        ([rg(0, T0 + H, T0 + 2 * H, 2), rg(1, T0, T0 + 3 * H, 2)], "unordered_minima"),
        ([rg(0, T0, T0 + H, 3, 4), rg(1, T0 + 2 * H, T0 + 3 * H, 3)], "round_decrease"),
    ],
)
def test_anomalies_are_detected(groups, kind):
    assert kind in {a.kind for a in rd.find_anomalies(groups)}


def test_null_round_row_group_is_not_pure():
    assert not rg(0, T0, T0 + H, 2, nulls=1).is_pure(2)


# --- transitions and complete days ----------------------------------------

def test_mixed_row_group_excludes_its_days_and_records_uncertainty():
    groups = daily(T0, 2, 2) + [rg(2, T0 + 2 * D, T0 + 2 * D + 5 * H, 2, 3)] + [
        rg(3 + i, T0 + 2 * D + 5 * H + i * H + timedelta(seconds=1), T0 + 2 * D + 6 * H + i * H, 3) for i in range(60)
    ]
    assert rd.find_anomalies(groups) == []
    days = rd.qualifying_days(rd.established_segments(groups, 3)[0])
    assert days[0] == T0 + 3 * D  # day of the mixed row group excluded
    obs = rd.round_observation(groups, 3)
    assert obs["start_transition"]["kind"] == "mixed_row_group"
    assert obs["mixed_row_groups"][0]["row_group"] == "s00:rg002"


def test_transition_exactly_between_row_groups_excludes_the_day_containing_the_gap():
    groups = [rg(0, T0, T0 + 10 * H, 2), rg(1, T0 + 10 * H + timedelta(seconds=1), T0 + 3 * D, 3)]
    obs = rd.round_observation(groups, 3)
    assert obs["start_transition"]["kind"] == "between_row_groups"
    assert rd.qualifying_days(rd.established_segments(groups, 3)[0]) == [T0 + D, T0 + 2 * D]


def test_unresolved_gap_containing_midnight_excludes_the_following_day():
    # Round 2 ends 23:59:59 on day 0; round 3 starts 00:00:01 on day 1: the gap contains midnight.
    groups = [rg(0, T0, T0 + D - timedelta(seconds=1), 2), rg(1, T0 + D + timedelta(seconds=1), T0 + 4 * D, 3)]
    assert rd.qualifying_days(rd.established_segments(groups, 3)[0])[0] == T0 + 2 * D


def test_mixed_row_group_crossing_midnight():
    groups = [rg(0, T0, T0 + 23 * H, 2), rg(1, T0 + 23 * H, T0 + D + H, 2, 3), rg(2, T0 + D + 2 * H, T0 + 5 * D, 3)]
    assert rd.qualifying_days(rd.established_segments(groups, 3)[0])[0] == T0 + 2 * D


def test_inclusive_extrema_at_day_boundaries():
    # Segment whose last inclusive maximum equals D+1 establishes day D.
    exact = rd.Segment(T0, T0 + D, "a", "b", 1)
    assert rd.qualifying_days(exact) == [T0]
    # One microsecond short does not (the last instant before D+1 is unresolved).
    short = rd.Segment(T0, T0 + D - timedelta(microseconds=1), "a", "b", 1)
    assert rd.qualifying_days(short) == []
    # A segment starting one microsecond after midnight does not establish that day.
    late = rd.Segment(T0 + timedelta(microseconds=1), T0 + 2 * D, "a", "b", 1)
    assert rd.qualifying_days(late) == [T0 + D]


def test_half_open_interval_overlap_uses_inclusive_extrema():
    start, end = T0 + D, T0 + 2 * D
    assert rg(0, T0, start, 2).overlaps(start, end)  # max == start overlaps
    assert not rg(1, end, end + H, 2).overlaps(start, end)  # min == end does not
    assert not rg(2, T0, start - timedelta(microseconds=1), 2).overlaps(start, end)


# --- window rule -----------------------------------------------------------

def _round3_layout(days=40, gap=None):
    groups = daily(T0, 3, 2) + [rg(3, T0 + 3 * D, T0 + 3 * D + 6 * H, 2, 3)]
    start = T0 + 3 * D + 6 * H + timedelta(seconds=1)
    groups += [rg(4, start, T0 + 4 * D + H, 3)]
    cursor, index = T0 + 4 * D + H + timedelta(seconds=1), 5
    end = T0 + (4 + days) * D
    while cursor < end:
        nxt = min(cursor + 6 * H, end)
        groups.append(rg(index, cursor, nxt, 3))
        index += 1
        cursor = nxt + (gap if gap and index == 40 else timedelta(seconds=1))
    return groups


def test_window_rule_locks_baseline_and_exact_seven_day_window():
    groups = _round3_layout()
    assert rd.find_anomalies(groups) == []
    sel = rd.select_window(groups, 3)
    assert sel["status"] == "locked"
    assert sel["first_qualifying_day"] == "1970-01-05 00:00:00"
    assert sel["baseline"] == {"start_inclusive": "1970-01-05 00:00:00", "end_exclusive": "1970-02-02 00:00:00"}
    assert sel["window"]["start_inclusive"] == "1970-02-02 00:00:00"
    assert sel["window"]["end_exclusive"] == "1970-02-09 00:00:00"
    assert sel["window"]["minutes"] == rd.WINDOW_MINUTES == 10_080
    proj = sel["window_projection"]
    assert proj["all_round_values_in_overlapping_row_groups"] == [3]
    assert proj["exact_compressed_bytes_total"] == proj["row_group_count"] * (40 + 30 + 2 + 50)


def test_round_shorter_than_35_days_is_reported_not_shortened():
    sel = rd.select_window(_round3_layout(days=20), 3)
    assert sel["status"] == "insufficient_length"
    assert "window" not in sel


def test_gap_over_one_hour_inside_35_days_requires_review():
    sel = rd.select_window(_round3_layout(gap=H + timedelta(seconds=2)), 3)
    assert sel["status"] == "gap_review" and sel["gaps_over_review_threshold"]


def test_gap_of_exactly_one_hour_does_not_trigger_review():
    sel = rd.select_window(_round3_layout(gap=H), 3)
    assert sel["status"] == "locked"


def test_dataset_end_is_not_a_round_end():
    groups = _round3_layout(days=50)
    obs = rd.round_observation(groups, 3)
    assert obs["end_transition"]["kind"] == "dataset_observation_endpoint"
    assert obs["end_transition"]["round_end_established"] is False


def test_absent_round():
    assert rd.select_window(daily(T0, 5, 2), 3)["status"] == "round_absent"
    assert rd.round_observation(daily(T0, 5, 2), 3) == {"round": 3, "observed": False}


def test_round_end_requires_a_row_group_wholly_above_the_round():
    groups = daily(T0, 2, 4) + [rg(2, T0 + 2 * D, T0 + 2 * D + H, 4, 5)]
    assert rd.round_ended(groups, 4) is None  # mixed 4/5: round 4 may continue
    groups.append(rg(3, T0 + 2 * D + 2 * H, T0 + 3 * D, 5))
    assert rd.round_ended(groups, 4).key == "s00:rg003"


def test_four_field_projection_is_exact_and_ignores_other_fields():
    groups = [rg(i, T0 + i * H, T0 + i * H + timedelta(minutes=59), 3, sizes={**SIZES, "user_id": 100 + i}) for i in range(5)]
    proj = rd.interval_projection(groups, T0 + H, T0 + 3 * H)
    assert proj["row_group_ranges"] == {"0": "1-2"}
    assert proj["exact_compressed_bytes_by_field"]["user_id"] == 101 + 102
    assert proj["exact_compressed_bytes_total"] == (101 + 102) + 2 * (30 + 2 + 50)
    assert "it" not in proj["exact_compressed_bytes_by_field"]


# --- regression against the approved round-2 selection ---------------------

def test_rule_reproduces_the_approved_round2_first_day_from_local_manifests():
    root = Path(__file__).resolve().parents[1]
    paths = [root / "outputs" / f"step_4_gate_a{s}_footer_metadata.json" for s in ("", "2", "3")]
    if not all(p.exists() for p in paths):
        pytest.skip("local Gate A manifests not present")
    groups = []
    for path in paths:
        for shard in json.loads(path.read_text())["shards"]:
            groups += rd.row_groups_from_summaries(shard["shard"], shard["row_groups"])
    groups = rd.ordered(groups)
    assert rd.find_anomalies(groups) == []
    sel = rd.select_window(groups, 2)
    # Earlier approved selection: first whole round-2 day 1970-02-21, baseline [02-21, 03-21).
    assert sel["status"] == "locked"
    assert sel["first_qualifying_day"] == "1970-02-21 00:00:00"
    assert sel["baseline"] == {"start_inclusive": "1970-02-21 00:00:00", "end_exclusive": "1970-03-21 00:00:00"}
    obs = rd.round_observation(groups, 2)
    assert obs["mixed_row_groups"][0]["row_group"] == "s03:rg085"
    assert obs["end_transition"]["kind"] == "dataset_observation_endpoint"
