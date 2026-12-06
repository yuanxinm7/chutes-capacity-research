"""Footer-only rehash-round boundary discovery and prospective window selection.

Pure functions (no I/O) over Parquet row-group footer summaries, as produced by
``map_shard_row_groups`` and stored in the Gate A/A2/A3 manifests.  Everything
here is derived from writer-produced statistics: row counts, inclusive
``started_at`` minima/maxima, inclusive ``rehash_round`` minima/maxima, null
counts and compressed column-chunk sizes.  No request records are read.

Ordering assumptions (validated, never assumed silently)
-------------------------------------------------------
Row groups, taken in (shard, index) order, must have complete statistics, zero
``rehash_round`` nulls, non-decreasing timestamp minima, no overlapping
timestamp ranges, and non-decreasing round numbers that never skip a value.
Any violation is reported as an :class:`Anomaly`; callers stop for review.

Complete-day rule (approved)
----------------------------
A normalized day ``[D, D+1)`` qualifies for round ``r`` only if it lies inside a
maximal run of consecutive row groups that are each *pure* round ``r``
(``rehash_round`` min = max = ``r``, zero round nulls), with the run's first
inclusive minimum ``<= D`` and its last inclusive maximum ``>= D+1``.  The
interval between a pure-``r`` row group and an adjacent row group of any other
or mixed round is unresolved (the transition may lie anywhere in it), so a day
touching such an interval or a mixed row group never qualifies.  A day beyond
the last inspected row group is not established (the dataset observation
endpoint is not a round end).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Iterable, Mapping, Sequence

RANKING_FIELDS: tuple[str, ...] = ("user_id", "chute_id", "rehash_round", "started_at")
DAY = timedelta(days=1)
BASELINE_DAYS = 28
WINDOW_DAYS = 7
WINDOW_MINUTES = WINDOW_DAYS * 24 * 60  # 10,080
GAP_REVIEW_THRESHOLD = timedelta(hours=1)


@dataclass(frozen=True)
class RowGroup:
    shard: int
    index: int
    num_rows: int
    started_at_min: datetime | None
    started_at_max: datetime | None
    rehash_round_min: int | None
    rehash_round_max: int | None
    rehash_round_nulls: int | None
    compressed_column_sizes: Mapping[str, int] = field(default_factory=dict)

    @property
    def key(self) -> str:
        return f"s{self.shard:02d}:rg{self.index:03d}"

    def is_pure(self, round_number: int) -> bool:
        return (
            self.rehash_round_min == round_number
            and self.rehash_round_max == round_number
            and self.rehash_round_nulls == 0
        )

    def contains_round(self, round_number: int) -> bool:
        return (
            self.rehash_round_min is not None
            and self.rehash_round_max is not None
            and self.rehash_round_min <= round_number <= self.rehash_round_max
        )

    def overlaps(self, start: datetime, end: datetime) -> bool:
        """Conservative overlap of inclusive [min, max] with half-open [start, end)."""
        return self.started_at_max >= start and self.started_at_min < end


@dataclass(frozen=True)
class Anomaly:
    kind: str
    detail: str
    row_groups: tuple[str, ...]


def _ts(value: Any) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value))


def row_groups_from_summaries(shard: int, summaries: Iterable[Mapping[str, Any]]) -> list[RowGroup]:
    """Normalize manifest row-group dictionaries for one shard."""
    groups = []
    for summary in summaries:
        nulls = summary.get("null_counts") or {}
        groups.append(
            RowGroup(
                shard=int(shard),
                index=int(summary["index"]),
                num_rows=int(summary["num_rows"]),
                started_at_min=_ts(summary.get("started_at_min")),
                started_at_max=_ts(summary.get("started_at_max")),
                rehash_round_min=summary.get("rehash_round_min"),
                rehash_round_max=summary.get("rehash_round_max"),
                rehash_round_nulls=nulls.get("rehash_round"),
                compressed_column_sizes={k: int(v) for k, v in (summary.get("compressed_column_sizes") or {}).items()},
            )
        )
    return groups


def ordered(row_groups: Iterable[RowGroup]) -> list[RowGroup]:
    return sorted(row_groups, key=lambda rg: (rg.shard, rg.index))


def find_anomalies(row_groups: Sequence[RowGroup]) -> list[Anomaly]:
    """Validate the ordering assumptions over row groups in (shard, index) order."""
    groups = ordered(row_groups)
    anomalies: list[Anomaly] = []
    for rg in groups:
        if None in (rg.started_at_min, rg.started_at_max, rg.rehash_round_min, rg.rehash_round_max):
            anomalies.append(Anomaly("missing_statistics", "timestamp or round min/max absent", (rg.key,)))
            continue
        if rg.rehash_round_nulls is None:
            anomalies.append(Anomaly("missing_statistics", "rehash_round null count absent", (rg.key,)))
        elif rg.rehash_round_nulls > 0:
            anomalies.append(Anomaly("null_round_values", f"{rg.rehash_round_nulls} null rehash_round values", (rg.key,)))
        if rg.started_at_max < rg.started_at_min:
            anomalies.append(Anomaly("invalid_statistics", "started_at max precedes min", (rg.key,)))
        if rg.rehash_round_max < rg.rehash_round_min:
            anomalies.append(Anomaly("invalid_statistics", "rehash_round max below min", (rg.key,)))
        elif rg.rehash_round_max - rg.rehash_round_min > 1:
            anomalies.append(Anomaly("round_skip", f"row group spans rounds {rg.rehash_round_min}-{rg.rehash_round_max}", (rg.key,)))
    for previous, current in zip(groups, groups[1:]):
        if None in (previous.started_at_min, previous.started_at_max, previous.rehash_round_max,
                    current.started_at_min, current.started_at_max, current.rehash_round_min):
            continue
        pair = (previous.key, current.key)
        if current.started_at_min < previous.started_at_min:
            anomalies.append(Anomaly("unordered_minima", "timestamp minima decrease", pair))
        if current.started_at_min < previous.started_at_max:
            anomalies.append(Anomaly("overlap", "row-group timestamp ranges overlap", pair))
        if current.rehash_round_min < previous.rehash_round_max:
            anomalies.append(Anomaly("round_decrease", f"round {previous.rehash_round_max} followed by {current.rehash_round_min}", pair))
        elif current.rehash_round_min > previous.rehash_round_max + 1:
            anomalies.append(Anomaly("round_skip", f"round {previous.rehash_round_max} followed by {current.rehash_round_min}", pair))
    return anomalies


def round_ended(row_groups: Sequence[RowGroup], round_number: int) -> RowGroup | None:
    """First row group whose metadata establishes that ``round_number`` has ended.

    Under the validated ordering assumptions, a row group whose *minimum* round
    exceeds ``round_number`` contains no such rows and no later row group can.
    A mixed row group whose maximum exceeds ``round_number`` but whose minimum
    does not is compatible with the round continuing inside it, so it does not
    end the round.
    """
    for rg in ordered(row_groups):
        if rg.rehash_round_min is not None and rg.rehash_round_min > round_number:
            return rg
    return None


@dataclass(frozen=True)
class Segment:
    """A maximal run of consecutive pure row groups for one round."""

    start: datetime  # first row group's inclusive minimum
    end: datetime  # last row group's inclusive maximum
    first: str
    last: str
    row_group_count: int


def established_segments(row_groups: Sequence[RowGroup], round_number: int) -> list[Segment]:
    groups = ordered(row_groups)
    segments: list[Segment] = []
    run: list[RowGroup] = []

    def close() -> None:
        if run:
            segments.append(Segment(run[0].started_at_min, run[-1].started_at_max, run[0].key, run[-1].key, len(run)))
            run.clear()

    for rg in groups:
        if rg.is_pure(round_number) and rg.started_at_min is not None and rg.started_at_max is not None:
            run.append(rg)
        else:
            close()
    close()
    return segments


def ceil_day(value: datetime) -> datetime:
    floor = datetime(value.year, value.month, value.day)
    return floor if floor == value else floor + DAY


def floor_day(value: datetime) -> datetime:
    return datetime(value.year, value.month, value.day)


def qualifying_days(segment: Segment) -> list[datetime]:
    """Every normalized day [D, D+1) with segment.start <= D and D+1 <= segment.end."""
    days = []
    day = ceil_day(segment.start)
    while day + DAY <= segment.end:
        days.append(day)
        day += DAY
    return days


def _gaps_within(row_groups: Sequence[RowGroup], start: datetime, end: datetime) -> list[dict[str, Any]]:
    groups = ordered(row_groups)
    gaps = []
    for previous, current in zip(groups, groups[1:]):
        gap_start, gap_end = previous.started_at_max, current.started_at_min
        if gap_end <= gap_start:
            continue
        if gap_end > start and gap_start < end:  # the open gap intersects [start, end)
            gaps.append(
                {
                    "after": previous.key,
                    "before": current.key,
                    "gap_start_exclusive": gap_start.isoformat(sep=" "),
                    "gap_end_exclusive": gap_end.isoformat(sep=" "),
                    "seconds": (gap_end - gap_start).total_seconds(),
                }
            )
    return gaps


def overlapping(row_groups: Sequence[RowGroup], start: datetime, end: datetime) -> list[RowGroup]:
    return [rg for rg in ordered(row_groups) if rg.overlaps(start, end)]


def interval_projection(row_groups: Sequence[RowGroup], start: datetime, end: datetime,
                        fields: Sequence[str] = RANKING_FIELDS) -> dict[str, Any]:
    """Exact metadata projection for [start, end): overlapping row groups and field bytes."""
    members = overlapping(row_groups, start, end)
    missing = sorted({f for rg in members for f in fields if f not in rg.compressed_column_sizes})
    if missing:
        raise ValueError(f"compressed sizes absent for fields {missing}")
    by_shard: dict[int, list[int]] = {}
    for rg in members:
        by_shard.setdefault(rg.shard, []).append(rg.index)
    for shard, indices in by_shard.items():
        if indices != list(range(indices[0], indices[-1] + 1)):
            raise ValueError(f"overlapping row groups of shard {shard} are not contiguous")
    per_field = {f: sum(rg.compressed_column_sizes[f] for rg in members) for f in fields}
    straddling = [rg.key for rg in members if rg.started_at_min < start or rg.started_at_max >= end]
    return {
        "start_inclusive": start.isoformat(sep=" "),
        "end_exclusive": end.isoformat(sep=" "),
        "shards": sorted(by_shard),
        "row_group_ranges": {str(s): f"{ix[0]}-{ix[-1]}" for s, ix in sorted(by_shard.items())},
        "row_group_count": len(members),
        "row_group_keys": [rg.key for rg in members],
        "boundary_row_groups_extending_outside_interval": straddling,
        "all_round_values_in_overlapping_row_groups": sorted(
            {v for rg in members for v in (rg.rehash_round_min, rg.rehash_round_max)}
        ),
        "exact_all_chute_rows_in_overlapping_row_groups": sum(rg.num_rows for rg in members),
        "exact_compressed_bytes_by_field": per_field,
        "exact_compressed_bytes_total": sum(per_field.values()),
    }


def round_observation(row_groups: Sequence[RowGroup], round_number: int) -> dict[str, Any]:
    """Metadata-supported extent and uncertainty for one round."""
    groups = ordered(row_groups)
    containing = [rg for rg in groups if rg.contains_round(round_number)]
    if not containing:
        return {"round": round_number, "observed": False}
    segments = established_segments(groups, round_number)
    mixed = [rg for rg in containing if not rg.is_pure(round_number)]
    position = {rg.key: i for i, rg in enumerate(groups)}
    first, last = containing[0], containing[-1]
    # Start transition: inside a mixed first row group, or in the open gap after the
    # preceding row group, or unobserved if the round is present from the first group.
    i = position[first.key]
    if not first.is_pure(round_number):
        start_uncertainty: dict[str, Any] = {
            "kind": "mixed_row_group",
            "row_group": first.key,
            "unresolved_from_inclusive": first.started_at_min.isoformat(sep=" "),
            "unresolved_to_inclusive": first.started_at_max.isoformat(sep=" "),
        }
    elif i > 0:
        before = groups[i - 1]
        start_uncertainty = {
            "kind": "between_row_groups",
            "previous_row_group": before.key,
            "unresolved_after_exclusive": before.started_at_max.isoformat(sep=" "),
            "unresolved_before_exclusive": first.started_at_min.isoformat(sep=" "),
        }
    else:
        start_uncertainty = {"kind": "present_from_first_inspected_row_group"}
    end_uncertainty: dict[str, Any]
    j = position[last.key]
    if j + 1 < len(groups):
        after = groups[j + 1]
        end_uncertainty = {
            "kind": "mixed_row_group" if not last.is_pure(round_number) else "between_row_groups",
            "last_established_timestamp": (segments[-1].end.isoformat(sep=" ") if segments else None),
            "next_row_group": after.key,
            "next_row_group_min_round": after.rehash_round_min,
            "round_end_established": bool(after.rehash_round_min is not None and after.rehash_round_min > round_number),
        }
    else:
        end_uncertainty = {
            "kind": "dataset_observation_endpoint",
            "last_observed_timestamp": last.started_at_max.isoformat(sep=" "),
            "round_end_established": False,
        }
    return {
        "round": round_number,
        "observed": True,
        "first_row_group": first.key,
        "last_row_group": last.key,
        "first_shard": first.shard,
        "last_shard": last.shard,
        "metadata_min_started_at": min(rg.started_at_min for rg in containing).isoformat(sep=" "),
        "metadata_max_started_at": max(rg.started_at_max for rg in containing).isoformat(sep=" "),
        "pure_segments": [
            {"start_inclusive": s.start.isoformat(sep=" "), "end_inclusive": s.end.isoformat(sep=" "),
             "first_row_group": s.first, "last_row_group": s.last, "row_group_count": s.row_group_count}
            for s in segments
        ],
        "mixed_row_groups": [
            {"row_group": rg.key, "started_at_min": rg.started_at_min.isoformat(sep=" "),
             "started_at_max": rg.started_at_max.isoformat(sep=" "), "rehash_round_min": rg.rehash_round_min,
             "rehash_round_max": rg.rehash_round_max, "num_rows": rg.num_rows}
            for rg in mixed
        ],
        "start_transition": start_uncertainty,
        "end_transition": end_uncertainty,
        "row_group_count": len(containing),
        "exact_rows_in_containing_row_groups": sum(rg.num_rows for rg in containing),
    }


def select_window(row_groups: Sequence[RowGroup], round_number: int) -> dict[str, Any]:
    """Apply the approved earliest-valid-window rule to one round.

    Status values: ``locked``, ``round_absent``, ``no_qualifying_day``,
    ``insufficient_length`` (fewer than 35 consecutive established days from the
    first qualifying day) and ``gap_review`` (an adjacent row-group gap over one
    hour inside the 35 days).  Only ``locked`` yields a window; the rule never
    moves to a later start.
    """
    groups = ordered(row_groups)
    if not any(rg.contains_round(round_number) for rg in groups):
        return {"round": round_number, "status": "round_absent"}
    segments = established_segments(groups, round_number)
    candidates = [(segment, qualifying_days(segment)) for segment in segments]
    candidates = [(segment, days) for segment, days in candidates if days]
    if not candidates:
        return {"round": round_number, "status": "no_qualifying_day"}
    segment, days = candidates[0]
    first_day = days[0]
    span_end = first_day + (BASELINE_DAYS + WINDOW_DAYS) * DAY
    result: dict[str, Any] = {
        "round": round_number,
        "first_qualifying_day": first_day.isoformat(sep=" "),
        "segment_used": {"start_inclusive": segment.start.isoformat(sep=" "),
                          "end_inclusive": segment.end.isoformat(sep=" "),
                          "first_row_group": segment.first, "last_row_group": segment.last},
        "consecutive_qualifying_days_from_first": len(days),
        "rule": "earliest qualifying day; first 28 days reserved baseline; next 7 days ranking window",
    }
    if len(days) < BASELINE_DAYS + WINDOW_DAYS:
        result.update(status="insufficient_length",
                      detail=f"{len(days)} consecutive established complete days; 35 required")
        return result
    baseline = (first_day, first_day + BASELINE_DAYS * DAY)
    window = (baseline[1], span_end)
    assert window[1] - window[0] == WINDOW_DAYS * DAY
    gaps = _gaps_within(groups, first_day, span_end)
    large = [g for g in gaps if g["seconds"] > GAP_REVIEW_THRESHOLD.total_seconds()]
    result.update(
        baseline={"start_inclusive": baseline[0].isoformat(sep=" "), "end_exclusive": baseline[1].isoformat(sep=" ")},
        window={"start_inclusive": window[0].isoformat(sep=" "), "end_exclusive": window[1].isoformat(sep=" "),
                "minutes": int((window[1] - window[0]).total_seconds() // 60)},
        max_adjacent_gap_seconds_in_35_days=max((g["seconds"] for g in gaps), default=0.0),
        gaps_over_review_threshold=large,
    )
    if large:
        result["status"] = "gap_review"
        return result
    window_projection = interval_projection(groups, *window)
    if window_projection["all_round_values_in_overlapping_row_groups"] != [round_number]:
        raise AssertionError("containment violated: window overlaps a row group of another round")
    result.update(status="locked", window_projection=window_projection,
                  baseline_projection_informational=interval_projection(groups, *baseline))
    return result
