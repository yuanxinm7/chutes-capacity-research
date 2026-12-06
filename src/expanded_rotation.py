"""Step 5 B3a: expanded-window account rotations over the round-2 B2 derivatives.

This is a draw engine for the existing single-process checkpointed runner
(:mod:`src.checkpointed_rotation`); durability, resume, quarantine, locking,
telemetry and resource stops are the runner's.  The engine adds:

* observation windows of any whole number of days (14 and 42 here);
* the four approved round-1 transformations, reproduced exactly for 14-day
  windows (same named random streams, same account-order consumption);
* within-week rotation over any whole number of seven-day blocks;
* a regime-preserving whole-day rotation: complete days before the mixed
  transition day and complete days after it are rotated separately, and the
  transition day itself is held at its original timestamps;
* dominant-account-fixed variants that reuse the same draw's offsets;
* a 163840-cap sensitivity scenario using the same account offsets;
* companion offered-request and missing-token request-count vectors moved by
  the same account offsets as the filtered workload.

Shared account ordering (the seed mapping)
------------------------------------------
Random streams are consumed sequentially in a fixed account order, as in
round 1.  The order is tiered so that adding accounts can never change an
earlier account's offsets:

    tier 0: accounts with primary (cap 131072) workload in the window, ascending
    tier 1: further accounts with sensitivity (cap 163840) workload, ascending
    tier 2: further accounts with offered invocations only, ascending

Tier 0 alone is exactly the round-1 ordering of the primary derivative, so the
filtered-workload randomization is identical to what a primary-only run would
produce; sensitivity and offered-demand vectors reuse those same offsets for
every shared account.  Nested populations (primary within sensitivity within
offered) are verified, not assumed.

Nothing here imputes tokens, infers GPU work, or filters further.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
import hashlib
import inspect
import json
import math
from pathlib import Path
import random
import sys
from typing import Any, Mapping, Sequence

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from src import checkpointed_rotation as runner
from src import dataset_catalog as catalog

ENGINE_FORMAT_VERSION = 1
ENGINE_KIND = "step5_b3_expanded_window_rotation_run"
DAY_MINUTES = 1_440
WEEK_DAYS = 7
EXACT_FLOAT_INTEGER_LIMIT = 2**53
REAL_VECTOR_FILE = "real_vectors.parquet"
PRIMARY = "primary"
SENSITIVITY = "sensitivity"
SCENARIO_DERIVATIVES = {PRIMARY: "primary_cap_131072", SENSITIVITY: "sensitivity_cap_163840"}
TRANSFORMS = ("whole_day", "random_minute", "within_week", "regime_whole_day")


@dataclass(frozen=True)
class ExperimentDefinition:
    name: str
    transform: str
    scenario: str
    fixed: str | None  # None, "top10" or "dominant"
    offered: bool  # also produce offered and missing-token request-count vectors


EXPERIMENTS: dict[str, ExperimentDefinition] = {
    item.name: item
    for item in (
        ExperimentDefinition("whole_day", "whole_day", PRIMARY, None, True),
        ExperimentDefinition("top10_fixed", "whole_day", PRIMARY, "top10", True),
        ExperimentDefinition("random_minute", "random_minute", PRIMARY, None, True),
        ExperimentDefinition("within_week", "within_week", PRIMARY, None, True),
        ExperimentDefinition("regime_whole_day", "regime_whole_day", PRIMARY, None, True),
        ExperimentDefinition("dominant_fixed_whole_day", "whole_day", PRIMARY, "dominant", True),
        ExperimentDefinition("dominant_fixed_regime_whole_day", "regime_whole_day", PRIMARY, "dominant", True),
        ExperimentDefinition("whole_day_cap163840", "whole_day", SENSITIVITY, None, False),
        ExperimentDefinition("regime_whole_day_cap163840", "regime_whole_day", SENSITIVITY, None, False),
    )
}

OFFSET_DISTRIBUTIONS = {
    "whole_day": "Uniform integer {0,...,days-1} * 1440 minutes (stream 'whole_day'), circular over the whole window",
    "top10_fixed": "whole_day offsets reused; the window's top ten primary input-token accounts held at offset zero",
    "random_minute": "whole_day offset plus independent Uniform integer {0,...,1439} (stream 'within_day')",
    "within_week": (
        "independent Uniform integer {0,...,6} * 1440 within each consecutive seven-day block "
        "(streams 'first_half', 'second_half', then 'week_3', ...); no movement between blocks"
    ),
    "regime_whole_day": (
        "Uniform integer {0,...,pre_days-1} * 1440 circular within the complete pre-transition days (stream "
        "'regime_pre') and Uniform integer {0,...,post_days-1} * 1440 circular within the complete post-transition "
        "days (stream 'regime_post'); the mixed transition day is held at its original timestamps; nothing crosses "
        "an interval boundary"
    ),
    "dominant_fixed": "the same draw's offsets with the named dominant account held at offset zero (matched draws)",
    "cap163840": "the same draw's offsets applied to the 163840-cap sensitivity derivative (matched draws)",
}
P99_DEFINITION = runner.P99_DEFINITION
RNG_DESCRIPTION = (
    "Python random.Random (Mersenne Twister); per-draw named streams seeded from "
    "SHA-256(master_seed|draw_index|stream_label) (round-1 function); each stream consumed once per account "
    "in the tiered shared account order"
)
ACCOUNT_ORDER_DESCRIPTION = (
    "tier 0 primary-workload accounts ascending, then tier 1 sensitivity-only accounts ascending, then tier 2 "
    "offered-only accounts ascending; all restricted to the observation window"
)


# ---------------------------------------------------------------------------
# Window specification and layout
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RegimePartition:
    """Complete-day partition around a mixed transition day (a descriptive, data-derived boundary)."""

    transition_start: datetime
    transition_end: datetime
    observed_discontinuity: str = ""


@dataclass(frozen=True)
class WindowSpec:
    name: str
    start: datetime
    end: datetime
    master_seed: int
    experiments: tuple[str, ...]
    regime: RegimePartition | None = None
    dominant_account: str | None = None
    day_minutes: int = DAY_MINUTES


@dataclass(frozen=True)
class SourceFiles:
    """Round-2 B2 derivative files (block files) for each measure."""

    primary: tuple[Path, ...]
    sensitivity: tuple[Path, ...]
    offered: tuple[Path, ...]
    expected_sha256: Mapping[str, str] = field(default_factory=dict)

    def by_kind(self) -> dict[str, tuple[Path, ...]]:
        return {PRIMARY: self.primary, SENSITIVITY: self.sensitivity, "offered": self.offered}


@dataclass(frozen=True)
class Layout:
    minutes: int
    days: int
    week_minutes: int
    weeks: int | None
    pre_minutes: int | None
    transition_minutes: int | None
    post_minutes: int | None

    @property
    def transition_range(self) -> tuple[int, int] | None:
        if self.pre_minutes is None or self.transition_minutes is None:
            return None
        return self.pre_minutes, self.pre_minutes + self.transition_minutes


def _minutes_between(start: datetime, end: datetime) -> int:
    seconds = (end - start).total_seconds()
    if seconds % 60:
        raise ValueError("timestamps must be minute aligned")
    return int(seconds // 60)


def window_layout(spec: WindowSpec) -> Layout:
    """Validate a window specification and return its minute layout."""
    day = spec.day_minutes
    if day <= 0:
        raise ValueError("day_minutes must be positive")
    minutes = _minutes_between(spec.start, spec.end)
    if minutes <= 0 or minutes % day:
        raise ValueError("the window must contain a positive whole number of days")
    if not spec.experiments or len(set(spec.experiments)) != len(spec.experiments):
        raise ValueError("experiments must be a non-empty list of unique names")
    unknown = set(spec.experiments) - set(EXPERIMENTS)
    if unknown:
        raise ValueError(f"unknown experiments: {sorted(unknown)}")
    transforms = {EXPERIMENTS[name].transform for name in spec.experiments}
    week_minutes = WEEK_DAYS * day
    weeks = None
    if "within_week" in transforms:
        if minutes % week_minutes:
            raise ValueError("within-week rotation requires a whole number of seven-day blocks")
        weeks = minutes // week_minutes
    pre = transition = post = None
    if spec.regime is not None:
        pre = _minutes_between(spec.start, spec.regime.transition_start)
        transition = _minutes_between(spec.regime.transition_start, spec.regime.transition_end)
        post = _minutes_between(spec.regime.transition_end, spec.end)
        if transition != day:
            raise ValueError("the mixed transition interval must be exactly one complete day")
        if pre <= 0 or post <= 0 or pre % day or post % day:
            raise ValueError("pre- and post-transition intervals must each contain whole days")
    if "regime_whole_day" in transforms and spec.regime is None:
        raise ValueError("regime-preserving experiments require a regime partition")
    if any(EXPERIMENTS[name].fixed == "dominant" for name in spec.experiments) and not spec.dominant_account:
        raise ValueError("dominant-account-fixed experiments require a dominant account")
    return Layout(minutes, minutes // day, week_minutes, weeks, pre, transition, post)


def week_label(index: int) -> str:
    """Stream and period label of seven-day block ``index`` (round-1 names for the first two)."""
    return "first_half" if index == 0 else "second_half" if index == 1 else f"week_{index + 1}"


def period_labels(spec: WindowSpec, layout: Layout, experiment: str) -> tuple[str, ...]:
    if EXPERIMENTS[experiment].transform != "within_week":
        return ("full",)
    assert layout.weeks is not None
    names = ("first_half", "second_half") if layout.weeks == 2 else tuple(f"week_{k + 1}" for k in range(layout.weeks))
    return ("full",) + names


def period_range(layout: Layout, period: str) -> tuple[int, int]:
    if period == "full":
        return 0, layout.minutes
    if period == "first_half":
        return 0, layout.week_minutes
    if period == "second_half":
        return layout.week_minutes, 2 * layout.week_minutes
    if period.startswith("week_"):
        index = int(period[len("week_"):]) - 1
        return index * layout.week_minutes, (index + 1) * layout.week_minutes
    if layout.transition_range is not None:
        first, last = layout.transition_range
        if period == "pre_transition":
            return 0, first
        if period == "transition_day":
            return first, last
        if period == "post_transition":
            return last, layout.minutes
    raise ValueError(f"unknown period {period!r}")


def expected_groups(spec: WindowSpec, layout: Layout) -> list[tuple[str, str]]:
    return [(name, period) for name in spec.experiments for period in period_labels(spec, layout, name)]


def real_periods(spec: WindowSpec, layout: Layout) -> tuple[str, ...]:
    periods = ["full"]
    if layout.weeks is not None:
        periods.extend(period_labels(spec, layout, "within_week")[1:])
    if layout.transition_range is not None:
        periods.extend(["pre_transition", "transition_day", "post_transition"])
    return tuple(periods)


def scenarios_used(spec: WindowSpec) -> tuple[str, ...]:
    used = {EXPERIMENTS[name].scenario for name in spec.experiments}
    return tuple(name for name in (PRIMARY, SENSITIVITY) if name in used)


# ---------------------------------------------------------------------------
# Offsets
# ---------------------------------------------------------------------------


def needed_streams(spec: WindowSpec, layout: Layout) -> tuple[str, ...]:
    transforms = {EXPERIMENTS[name].transform for name in spec.experiments}
    streams: list[str] = []
    if transforms & {"whole_day", "random_minute"}:
        streams.append("whole_day")
    if "random_minute" in transforms:
        streams.append("within_day")
    if "within_week" in transforms:
        assert layout.weeks is not None
        streams.extend(week_label(k) for k in range(layout.weeks))
    if "regime_whole_day" in transforms:
        streams.extend(["regime_pre", "regime_post"])
    return tuple(streams)


def make_offsets(
    account_order: Sequence[str], *, master_seed: int, draw_index: int, spec: WindowSpec, layout: Layout
) -> dict[str, list[int]]:
    """Offsets (minutes) per named stream, one value per account in ``account_order``.

    Each stream is an independent Mersenne Twister seeded by the round-1
    ``_derived_seed`` and consumed once per account in order, so for a 14-day
    window the 'whole_day', 'within_day', 'first_half' and 'second_half'
    streams equal :func:`src.dataset_catalog.make_account_rotation_offsets`.
    """
    if len(set(account_order)) != len(account_order) or any(not account for account in account_order):
        raise ValueError("account_order must contain unique non-empty account IDs")
    day = spec.day_minutes
    ranges: dict[str, tuple[int, int]] = {}
    for stream in needed_streams(spec, layout):
        if stream == "whole_day":
            ranges[stream] = (layout.days, day)
        elif stream == "within_day":
            ranges[stream] = (day, 1)
        elif stream == "regime_pre":
            ranges[stream] = (layout.pre_minutes // day, day)  # type: ignore[operator]
        elif stream == "regime_post":
            ranges[stream] = (layout.post_minutes // day, day)  # type: ignore[operator]
        else:
            ranges[stream] = (WEEK_DAYS, day)
    offsets: dict[str, list[int]] = {}
    for stream, (count, unit) in ranges.items():
        rng = random.Random(catalog._derived_seed(master_seed, draw_index, stream))
        offsets[stream] = [rng.randrange(count) * unit for _ in account_order]
    return offsets


def _offset_column(stream: str) -> str:
    return f"off_{stream}"


def offsets_table(
    account_order: Sequence[str], offsets: Mapping[str, Sequence[int]], top10: Sequence[str], dominant: str | None
) -> pa.Table:
    top = set(top10)
    columns: dict[str, pa.Array] = {"user_id": pa.array(list(account_order), type=pa.string())}
    for stream, values in offsets.items():
        columns[_offset_column(stream)] = pa.array(values, type=pa.int64())
    columns["is_top10"] = pa.array([account in top for account in account_order], type=pa.bool_())
    columns["is_dominant"] = pa.array([account == dominant for account in account_order], type=pa.bool_())
    return pa.table(columns)


# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------


def _ts(value: datetime) -> str:
    return f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S')}'"


def _files(paths: Sequence[Path]) -> str:
    return "[" + ", ".join("'" + str(path).replace("'", "''") + "'" for path in paths) + "]"


def mapped_index_sql(transform: str, fixed: str | None, layout: Layout) -> str:
    """SQL mapping ``minute_index`` to its shifted minute index for one account row."""
    i = "minute_index"
    n = layout.minutes
    if transform == "real":
        return i
    if transform == "whole_day":
        core = f"(({i} + {_offset_column('whole_day')}) % {n})"
    elif transform == "random_minute":
        core = f"(({i} + {_offset_column('whole_day')} + {_offset_column('within_day')}) % {n})"
    elif transform == "within_week":
        assert layout.weeks is not None
        w = layout.week_minutes
        week = f"({i} // {w})"
        cases = " ".join(f"WHEN {k} THEN {_offset_column(week_label(k))}" for k in range(layout.weeks))
        core = f"({week} * {w} + (({i} - {week} * {w} + (CASE {week} {cases} END)) % {w}))"
    elif transform == "regime_whole_day":
        assert layout.pre_minutes is not None and layout.transition_minutes is not None and layout.post_minutes is not None
        p, boundary, q = layout.pre_minutes, layout.pre_minutes + layout.transition_minutes, layout.post_minutes
        core = (
            f"(CASE WHEN {i} < {p} THEN (({i} + {_offset_column('regime_pre')}) % {p}) "
            f"WHEN {i} < {boundary} THEN {i} "
            f"ELSE {boundary} + (({i} - {boundary} + {_offset_column('regime_post')}) % {q}) END)"
        )
    else:
        raise ValueError(f"unknown transform {transform!r}")
    if fixed is None:
        return core
    flag = {"top10": "is_top10", "dominant": "is_dominant"}[fixed]
    return f"(CASE WHEN {flag} THEN {i} ELSE {core} END)"


@dataclass
class MeasureVectors:
    """Aligned aggregate minute vectors (the full observation grid, zero minutes included)."""

    request_count: list[int]
    it_tokens: list[float]
    ot_tokens: list[float]
    offered_request_count: list[int] | None
    missing_token_request_count: list[int] | None

    def sliced(self, first: int, last: int) -> "MeasureVectors":
        return MeasureVectors(
            self.request_count[first:last],
            self.it_tokens[first:last],
            self.ot_tokens[first:last],
            None if self.offered_request_count is None else self.offered_request_count[first:last],
            None if self.missing_token_request_count is None else self.missing_token_request_count[first:last],
        )


def rotate_measures(
    connection: duckdb.DuckDBPyConnection,
    sources: SourceFiles,
    spec: WindowSpec,
    layout: Layout,
    *,
    transform: str,
    fixed: str | None,
    scenario: str,
    include_offered: bool,
    offsets_relation: str = "b3_offsets",
) -> MeasureVectors:
    """Aggregate the scenario derivative (and optionally the offered derivative) under one rotation."""
    mapped = mapped_index_sql(transform, fixed, layout)
    window = f"s.minute_start >= {_ts(spec.start)} AND s.minute_start < {_ts(spec.end)}"
    index = f"date_diff('minute', {_ts(spec.start)}, s.minute_start)"
    token_files = sources.primary if scenario == PRIMARY else sources.sensitivity
    parts = [
        f"""tok AS (
            SELECT {mapped} AS mi, sum(request_count) AS r, sum(it_tokens_sum) AS it, sum(ot_tokens_sum) AS ot
            FROM (SELECT {index} AS minute_index, s.request_count, s.it_tokens_sum, s.ot_tokens_sum, o.*
                  FROM read_parquet({_files(token_files)}) AS s JOIN {offsets_relation} AS o USING (user_id)
                  WHERE {window})
            GROUP BY 1)"""
    ]
    select = "coalesce(tok.r, 0)::BIGINT, coalesce(tok.it, 0)::DOUBLE, coalesce(tok.ot, 0)::DOUBLE"
    joins = "LEFT JOIN tok USING (mi)"
    if include_offered:
        parts.append(
            f"""off AS (
            SELECT {mapped} AS mi, sum(offered_request_count) AS q, sum(jointly_missing_it_ot_requests) AS m
            FROM (SELECT {index} AS minute_index, s.offered_request_count, s.jointly_missing_it_ot_requests, o.*
                  FROM read_parquet({_files(sources.offered)}) AS s JOIN {offsets_relation} AS o USING (user_id)
                  WHERE {window})
            GROUP BY 1)"""
        )
        select += ", coalesce(off.q, 0)::BIGINT, coalesce(off.m, 0)::BIGINT"
        joins += " LEFT JOIN off USING (mi)"
    sql = (
        "WITH " + ", ".join(parts) + f", grid AS (SELECT range AS mi FROM range({layout.minutes})) "
        f"SELECT grid.mi, {select} FROM grid {joins} ORDER BY grid.mi"
    )
    result = connection.execute(sql).fetchnumpy()
    names = list(result)
    if len(result[names[0]]) != layout.minutes or not np.array_equal(result[names[0]], np.arange(layout.minutes)):
        raise RuntimeError("rotation did not return the complete observation-minute grid")
    return MeasureVectors(
        request_count=result[names[1]].tolist(),
        it_tokens=result[names[2]].astype(np.float64).tolist(),
        ot_tokens=result[names[3]].astype(np.float64).tolist(),
        offered_request_count=result[names[4]].tolist() if include_offered else None,
        missing_token_request_count=result[names[5]].tolist() if include_offered else None,
    )


# ---------------------------------------------------------------------------
# Statistics and tables
# ---------------------------------------------------------------------------

VECTOR_SCHEMA = pa.schema(
    [
        pa.field("experiment", pa.string()),
        pa.field("draw_index", pa.int32()),
        pa.field("period", pa.string()),
        pa.field("minute_start", pa.timestamp("us")),
        pa.field("request_count", pa.int64()),
        pa.field("it_tokens_sum", pa.float64()),
        pa.field("ot_tokens_sum", pa.float64()),
        pa.field("offered_request_count", pa.int64()),
        pa.field("missing_token_request_count", pa.int64()),
    ]
)
CORE_METRICS = runner.METRIC_FIELDS  # round-1 metric names and types, unchanged
OFFERED_METRICS = (
    "offered_request_count_total",
    "offered_request_count_p99",
    "offered_request_count_max",
    "missing_token_request_count_total",
    "missing_token_request_count_p99",
    "missing_token_request_count_max",
)
TRANSITION_METRICS = (
    "transition_day_input_tokens_max",
    "transition_day_output_tokens_max",
    "transition_day_offered_request_count_max",
    "top1pct_input_minutes_in_transition_day",
    "top1pct_output_minutes_in_transition_day",
    "top1pct_offered_minutes_in_transition_day",
)
METRIC_FIELDS = CORE_METRICS + OFFERED_METRICS + TRANSITION_METRICS
_INTEGER = {
    "minutes",
    "request_count_total",
    "request_count_max",
    "offered_request_count_total",
    "offered_request_count_max",
    "missing_token_request_count_total",
    "missing_token_request_count_max",
    "transition_day_offered_request_count_max",
    "top1pct_input_minutes_in_transition_day",
    "top1pct_output_minutes_in_transition_day",
    "top1pct_offered_minutes_in_transition_day",
}
STATISTICS_SCHEMA = pa.schema(
    [pa.field("experiment", pa.string()), pa.field("draw_index", pa.int32()), pa.field("period", pa.string())]
    + [pa.field(name, pa.int64() if name in _INTEGER else pa.float64()) for name in METRIC_FIELDS]
)


def busiest_count(minutes: int) -> int:
    """Size of the busiest-1% minute set, ceil(n/100)."""
    return (minutes + 99) // 100


def _top_in_range(values: Sequence[float | int], first: int, last: int) -> int:
    ranked = catalog.rank_busiest_minute_indices(values)[: busiest_count(len(values))]
    return sum(1 for index in ranked if first <= index < last)


def vector_metrics(vectors: MeasureVectors, transition: tuple[int, int] | None) -> dict[str, Any]:
    """Round-1 metrics (exactly :func:`catalog._vector_metrics`) plus companion and transition-day metrics."""
    n = len(vectors.request_count)
    core = catalog._vector_metrics(
        catalog.MinuteDemandVector(
            minute_starts=(None,) * n,  # only its length is used
            request_counts=tuple(vectors.request_count),
            input_tokens=tuple(vectors.it_tokens),
            output_tokens=tuple(vectors.ot_tokens),
        )
    )
    metrics: dict[str, Any] = dict(core)
    offered, missing = vectors.offered_request_count, vectors.missing_token_request_count
    metrics.update(
        {
            "offered_request_count_total": None if offered is None else sum(offered),
            "offered_request_count_p99": None if offered is None else catalog.empirical_p99(offered),
            "offered_request_count_max": None if offered is None else max(offered),
            "missing_token_request_count_total": None if missing is None else sum(missing),
            "missing_token_request_count_p99": None if missing is None else catalog.empirical_p99(missing),
            "missing_token_request_count_max": None if missing is None else max(missing),
        }
    )
    if transition is None:
        metrics.update({name: None for name in TRANSITION_METRICS})
    else:
        first, last = transition
        metrics.update(
            {
                "transition_day_input_tokens_max": max(vectors.it_tokens[first:last]),
                "transition_day_output_tokens_max": max(vectors.ot_tokens[first:last]),
                "transition_day_offered_request_count_max": None if offered is None else max(offered[first:last]),
                "top1pct_input_minutes_in_transition_day": _top_in_range(vectors.it_tokens, first, last),
                "top1pct_output_minutes_in_transition_day": _top_in_range(vectors.ot_tokens, first, last),
                "top1pct_offered_minutes_in_transition_day": None
                if offered is None
                else _top_in_range(offered, first, last),
            }
        )
    return metrics


def _period_records(
    experiment: str, layout: Layout, vectors: MeasureVectors, periods: Sequence[str]
) -> list[tuple[str, str, MeasureVectors, dict[str, Any]]]:
    records = []
    for period in periods:
        first, last = period_range(layout, period)
        part = vectors if period == "full" else vectors.sliced(first, last)
        transition = layout.transition_range if period == "full" else None
        records.append((experiment, period, part, vector_metrics(part, transition)))
    return records


def build_tables(
    records: Sequence[tuple[str, str, MeasureVectors, dict[str, Any]]],
    *,
    draw_index: int,
    start: datetime,
    layout: Layout,
) -> tuple[pa.Table, pa.Table]:
    vector_parts = []
    statistic_rows: dict[str, list[Any]] = {name: [] for name in STATISTICS_SCHEMA.names}
    start_us = int((start - datetime(1970, 1, 1)).total_seconds()) * 1_000_000
    for experiment, period, vectors, metrics in records:
        first, last = period_range(layout, period)
        count = last - first
        minute_us = start_us + (np.arange(first, last, dtype=np.int64) * 60_000_000)
        offered = vectors.offered_request_count
        missing = vectors.missing_token_request_count
        vector_parts.append(
            pa.table(
                {
                    "experiment": pa.array([experiment] * count, type=pa.string()),
                    "draw_index": pa.array(np.full(count, draw_index, dtype=np.int32)),
                    "period": pa.array([period] * count, type=pa.string()),
                    "minute_start": pa.array(minute_us, type=pa.int64()).cast(pa.timestamp("us")),
                    "request_count": pa.array(vectors.request_count, type=pa.int64()),
                    "it_tokens_sum": pa.array(vectors.it_tokens, type=pa.float64()),
                    "ot_tokens_sum": pa.array(vectors.ot_tokens, type=pa.float64()),
                    "offered_request_count": pa.array(offered if offered is not None else [None] * count, type=pa.int64()),
                    "missing_token_request_count": pa.array(
                        missing if missing is not None else [None] * count, type=pa.int64()
                    ),
                },
                schema=VECTOR_SCHEMA,
            )
        )
        statistic_rows["experiment"].append(experiment)
        statistic_rows["draw_index"].append(draw_index)
        statistic_rows["period"].append(period)
        for name in METRIC_FIELDS:
            statistic_rows[name].append(metrics[name])
    vectors_table = pa.concat_tables(vector_parts)
    statistics_table = pa.table(
        {name: pa.array(values, type=STATISTICS_SCHEMA.field(name).type) for name, values in statistic_rows.items()}
    )
    return vectors_table, statistics_table


def _vector_hash(vectors: MeasureVectors) -> str:
    payload = [vectors.request_count, vectors.it_tokens, vectors.ot_tokens]
    if vectors.offered_request_count is not None:
        payload += [vectors.offered_request_count, vectors.missing_token_request_count]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()


def _totals(vectors: MeasureVectors) -> dict[str, Any]:
    return {
        "request_count": sum(vectors.request_count),
        "input_tokens": float(sum(vectors.it_tokens)),
        "output_tokens": float(sum(vectors.ot_tokens)),
        "offered_request_count": None if vectors.offered_request_count is None else sum(vectors.offered_request_count),
        "missing_token_request_count": None
        if vectors.missing_token_request_count is None
        else sum(vectors.missing_token_request_count),
    }


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------


def _sha256(path: Path) -> str:
    return runner.sha256_file(path)


def implementation_fingerprint() -> str:
    """Hash of this module's source and the round-1 functions it reuses."""
    parts = [
        Path(__file__).read_text(encoding="utf-8"),
        inspect.getsource(catalog._derived_seed),
        inspect.getsource(catalog.empirical_p99),
        inspect.getsource(catalog._vector_metrics),
        inspect.getsource(catalog.rank_busiest_minute_indices),
        str(ENGINE_FORMAT_VERSION),
    ]
    return hashlib.sha256("\n\0\n".join(parts).encode("utf-8")).hexdigest()


class ExpandedRotationEngine(runner.DrawEngine):
    """Draw engine for the round-2 B3 experiments (one window per run directory)."""

    kind = ENGINE_KIND

    def __init__(
        self,
        spec: WindowSpec,
        sources: SourceFiles,
        *,
        projected_temp_limit_bytes: int = 27 * 10**9,
        projected_temp_bytes_per_row: float = 0.0,
        projected_temp_fixed_bytes: int = 256 * 2**20,
    ):
        self.spec = spec
        self.sources = sources
        self.layout = window_layout(spec)
        self.projected_temp_limit_bytes = projected_temp_limit_bytes
        self.projected_temp_bytes_per_row = projected_temp_bytes_per_row
        self.projected_temp_fixed_bytes = projected_temp_fixed_bytes
        self.account_order: tuple[str, ...] = ()
        self.top10: tuple[str, ...] = ()
        self.real: dict[str, MeasureVectors] = {}

    # -- identity -------------------------------------------------------------
    def _verify_sources(self) -> dict[str, Any]:
        described: dict[str, Any] = {}
        for kind, paths in self.sources.by_kind().items():
            if not paths:
                raise runner.IncompatibleRunError(f"no {kind} derivative files supplied")
            entries = []
            for path in paths:
                resolved = Path(path).resolve()
                checksum = _sha256(resolved)
                expected = self.sources.expected_sha256.get(str(path)) or self.sources.expected_sha256.get(str(resolved))
                if expected is not None and checksum != expected:
                    raise runner.IncompatibleRunError(f"{resolved} checksum does not match its approved provenance")
                entries.append({"path": str(resolved), "sha256": checksum, "size_bytes": resolved.stat().st_size,
                                "expected_sha256_verified": expected is not None})
            described[kind] = entries
        return described

    def _window_sql(self) -> str:
        return f"minute_start >= {_ts(self.spec.start)} AND minute_start < {_ts(self.spec.end)}"

    def _summaries(self, connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        summaries: dict[str, Any] = {}
        for scenario, files in ((PRIMARY, self.sources.primary), (SENSITIVITY, self.sources.sensitivity)):
            row = connection.execute(
                f"""SELECT count(DISTINCT user_id), count(*), sum(request_count)::BIGINT, sum(it_tokens_sum),
                           sum(ot_tokens_sum), bool_and(it_tokens_sum = floor(it_tokens_sum)),
                           bool_and(ot_tokens_sum = floor(ot_tokens_sum)), min(it_tokens_sum), min(ot_tokens_sum)
                    FROM read_parquet({_files(files)}) WHERE {self._window_sql()}"""
            ).fetchall()[0]
            if not (row[5] and row[6]) or row[7] < 0 or row[8] < 0:
                raise RuntimeError(f"{scenario} token sums are not non-negative integers")
            if max(row[3], row[4]) >= EXACT_FLOAT_INTEGER_LIMIT:
                raise RuntimeError(f"{scenario} token totals exceed exact float64 integer range")
            summaries[scenario] = {
                "distinct_accounts": int(row[0]),
                "account_minute_rows": int(row[1]),
                "request_count": int(row[2]),
                "input_tokens": float(row[3]),
                "output_tokens": float(row[4]),
                "integer_valued_token_sums": True,
            }
        row = connection.execute(
            f"""SELECT count(DISTINCT user_id), count(*), sum(offered_request_count)::BIGINT,
                       sum(jointly_missing_it_ot_requests)::BIGINT
                FROM read_parquet({_files(self.sources.offered)}) WHERE {self._window_sql()}"""
        ).fetchall()[0]
        summaries["offered"] = {
            "distinct_accounts": int(row[0]),
            "account_minute_rows": int(row[1]),
            "offered_request_count": int(row[2]),
            "missing_token_request_count": int(row[3]),
        }
        return summaries

    def _accounts(self, connection: duckdb.DuckDBPyConnection, files: Sequence[Path]) -> list[str]:
        return [
            row[0]
            for row in connection.execute(
                f"SELECT DISTINCT user_id FROM read_parquet({_files(files)}) WHERE {self._window_sql()} ORDER BY user_id"
            ).fetchall()
        ]

    def _account_order(self, connection: duckdb.DuckDBPyConnection) -> tuple[tuple[str, ...], dict[str, Any]]:
        primary = self._accounts(connection, self.sources.primary)
        sensitivity = self._accounts(connection, self.sources.sensitivity)
        offered = self._accounts(connection, self.sources.offered)
        primary_set, sensitivity_set, offered_set = set(primary), set(sensitivity), set(offered)
        if not primary_set <= sensitivity_set <= offered_set:
            raise RuntimeError("account populations are not nested (primary within sensitivity within offered)")
        tiers = (
            primary,
            [account for account in sensitivity if account not in primary_set],
            [account for account in offered if account not in sensitivity_set],
        )
        order = tuple(tiers[0] + tiers[1] + tiers[2])

        def digest(items: Sequence[str]) -> str:
            return hashlib.sha256("\n".join(items).encode("utf-8")).hexdigest()

        description = {
            "description": ACCOUNT_ORDER_DESCRIPTION,
            "tier_counts": {"primary": len(tiers[0]), "sensitivity_only": len(tiers[1]), "offered_only": len(tiers[2])},
            "tier_sha256": {"primary": digest(tiers[0]), "sensitivity_only": digest(tiers[1]), "offered_only": digest(tiers[2])},
            "count": len(order),
            "sha256": digest(order),
            "sensitivity_only_accounts": tiers[1] if len(tiers[1]) <= 100 else None,
        }
        return order, description

    def _top10(self, connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
        rows = connection.execute(
            f"""SELECT user_id, sum(it_tokens_sum) FROM read_parquet({_files(self.sources.primary)})
                WHERE {self._window_sql()} GROUP BY user_id ORDER BY sum(it_tokens_sum) DESC, user_id ASC LIMIT 10"""
        ).fetchall()
        return [{"user_id": row[0], "input_tokens": float(row[1])} for row in rows]

    def _dominant(self, connection: duckdb.DuckDBPyConnection, summaries: dict[str, Any]) -> dict[str, Any] | None:
        """Exact concentration of the named account in each measure, by regime interval (one scan per source)."""
        account = self.spec.dominant_account
        if account is None:
            return None
        literal = "'" + account.replace("'", "''") + "'"
        if self.spec.regime is not None:
            interval = (
                f"CASE WHEN minute_start < {_ts(self.spec.regime.transition_start)} THEN 'pre_transition' "
                f"WHEN minute_start < {_ts(self.spec.regime.transition_end)} THEN 'transition_day' "
                "ELSE 'post_transition' END"
            )
        else:
            interval = "'full'"
        mine = f"FILTER (WHERE user_id = {literal})"

        def grouped(files: Sequence[Path], measures: Sequence[str]) -> dict[str, list[float]]:
            select = ", ".join(f"sum({m}), sum({m}) {mine}" for m in measures)
            rows = connection.execute(
                f"SELECT {interval} AS interval, count(*) {mine}, {select} FROM read_parquet({_files(files)}) "
                f"WHERE {self._window_sql()} GROUP BY 1"
            ).fetchall()
            values = {row[0]: [float(value or 0) for value in row[1:]] for row in rows}
            values["full"] = [sum(column) for column in zip(*values.values())] if "full" not in values else values["full"]
            return values

        def share(part: float, whole: float) -> float | None:
            return part / whole if whole else None

        token_measures = ("request_count", "it_tokens_sum", "ot_tokens_sum")
        primary = grouped(self.sources.primary, token_measures)
        sensitivity = grouped(self.sources.sensitivity, token_measures)
        offered = grouped(self.sources.offered, ("offered_request_count", "jointly_missing_it_ot_requests"))
        result: dict[str, Any] = {"user_id": account, "intervals": {}}
        names = ["full"] + ([] if self.spec.regime is None else ["pre_transition", "transition_day", "post_transition"])
        for name in names:
            entry: dict[str, Any] = {}
            for scenario, values in ((PRIMARY, primary), (SENSITIVITY, sensitivity)):
                active, requests, account_requests, it, account_it, ot, account_ot = values.get(name, [0.0] * 7)
                entry[scenario] = {
                    "account_active_minutes": int(active),
                    "account_requests": int(account_requests),
                    "account_input_tokens": account_it,
                    "account_output_tokens": account_ot,
                    "request_share": share(account_requests, requests),
                    "input_token_share": share(account_it, it),
                    "output_token_share": share(account_ot, ot),
                }
            active, offered_all, offered_mine, missing_all, missing_mine = offered.get(name, [0.0] * 5)
            entry["offered"] = {
                "account_active_minutes": int(active),
                "account_offered_requests": int(offered_mine),
                "account_missing_token_requests": int(missing_mine),
                "offered_request_share": share(offered_mine, offered_all),
                "missing_token_request_share": share(missing_mine, missing_all),
            }
            result["intervals"][name] = entry
        rank = connection.execute(
            f"""SELECT rank FROM (SELECT user_id, row_number() OVER (ORDER BY sum(it_tokens_sum) DESC, user_id) AS rank
                FROM read_parquet({_files(self.sources.primary)}) WHERE {self._window_sql()} GROUP BY user_id)
                WHERE user_id = {literal}"""
        ).fetchall()
        if not rank:
            raise RuntimeError("the dominant account has no primary workload in this window")
        result["primary_input_rank"] = int(rank[0][0])
        return result

    def _projected_temp(self, summaries: dict[str, Any]) -> int:
        rows = max(summaries[PRIMARY]["account_minute_rows"], summaries["offered"]["account_minute_rows"])
        return int(self.projected_temp_fixed_bytes + rows * self.projected_temp_bytes_per_row)

    def _register_offsets(self, connection: duckdb.DuckDBPyConnection, offsets: Mapping[str, Sequence[int]]) -> None:
        table = offsets_table(self.account_order, offsets, self.top10, self.spec.dominant_account)
        connection.register("b3_offsets_input", table)
        try:
            connection.execute("CREATE OR REPLACE TEMP TABLE b3_offsets AS SELECT * FROM b3_offsets_input")
        finally:
            connection.unregister("b3_offsets_input")

    def _compute_real(self, connection: duckdb.DuckDBPyConnection) -> dict[str, MeasureVectors]:
        self._register_offsets(connection, {})
        real = {}
        for scenario in scenarios_used(self.spec):
            real[scenario] = rotate_measures(
                connection, self.sources, self.spec, self.layout, transform="real", fixed=None,
                scenario=scenario, include_offered=scenario == PRIMARY,
            )
        return real

    def build_identity(self, connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        spec, layout = self.spec, self.layout
        source_description = self._verify_sources()
        summaries = self._summaries(connection)
        self.account_order, ordering = self._account_order(connection)
        top10 = self._top10(connection)
        self.top10 = tuple(item["user_id"] for item in top10)
        dominant = self._dominant(connection, summaries)
        if dominant is not None and spec.dominant_account not in self.account_order[: ordering["tier_counts"]["primary"]]:
            raise RuntimeError("the dominant account is not a primary-workload account")
        projected = self._projected_temp(summaries)
        if projected > self.projected_temp_limit_bytes:
            raise RuntimeError(f"projected temp {projected} exceeds {self.projected_temp_limit_bytes}: subdivision required")
        self.real = self._compute_real(connection)
        real_rows = []
        reference: dict[str, Any] = {}
        for scenario, vectors in self.real.items():
            name = "real" if scenario == PRIMARY else "real_cap163840"
            totals = _totals(vectors)
            expected = summaries[scenario]
            if (totals["request_count"], totals["input_tokens"], totals["output_tokens"]) != (
                expected["request_count"], expected["input_tokens"], expected["output_tokens"]
            ):
                raise RuntimeError(f"real {scenario} vector does not conserve the derivative totals")
            if scenario == PRIMARY and (
                totals["offered_request_count"], totals["missing_token_request_count"]
            ) != (summaries["offered"]["offered_request_count"], summaries["offered"]["missing_token_request_count"]):
                raise RuntimeError("real offered vector does not conserve the offered derivative totals")
            period_totals = {}
            for experiment, period, part, metrics in _period_records(name, layout, vectors, real_periods(spec, layout)):
                real_rows.append({"experiment": experiment, "period": period, **metrics})
                period_totals[period] = _totals(part)
            reference[scenario] = {"period_totals": period_totals, "transition_day_sha256": None,
                                   "transition_day_tokens_sha256": None}
            if layout.transition_range is not None:
                part = vectors.sliced(*layout.transition_range)
                reference[scenario]["transition_day_sha256"] = _vector_hash(part)
                reference[scenario]["transition_day_tokens_sha256"] = _vector_hash(
                    MeasureVectors(part.request_count, part.it_tokens, part.ot_tokens, None, None))
        identity = {
            "engine": {"kind": ENGINE_KIND, "format_version": ENGINE_FORMAT_VERSION},
            "runner_format_version": runner.RUNNER_FORMAT_VERSION,
            "window": {
                "name": spec.name,
                "start_inclusive": spec.start.isoformat(),
                "end_exclusive": spec.end.isoformat(),
                "minutes": layout.minutes,
                "days": layout.days,
                "day_minutes": spec.day_minutes,
                "weeks": layout.weeks,
            },
            "regime_partition": None
            if spec.regime is None
            else {
                "pre_transition": [spec.start.isoformat(), spec.regime.transition_start.isoformat()],
                "transition_day": [spec.regime.transition_start.isoformat(), spec.regime.transition_end.isoformat()],
                "post_transition": [spec.regime.transition_end.isoformat(), spec.end.isoformat()],
                "minutes": {"pre": layout.pre_minutes, "transition": layout.transition_minutes, "post": layout.post_minutes},
                "observed_discontinuity": spec.regime.observed_discontinuity,
                "status": "data-derived descriptive boundary; the whole mixed day is held fixed (implementation choice)",
            },
            "sources": source_description,
            "derivative_summaries": summaries,
            "seed_configuration": {
                "master_seed": spec.master_seed,
                "rng": RNG_DESCRIPTION,
                "streams": list(needed_streams(spec, layout)),
                "draw_identity": "draw content depends only on this identity and the non-negative integer draw_index",
            },
            "account_ordering": ordering,
            "top10_primary_input_accounts": top10,
            "dominant_account": dominant,
            "methodology": {
                "experiments": [asdict(EXPERIMENTS[name]) for name in spec.experiments],
                "offset_distributions": OFFSET_DISTRIBUTIONS,
                "joint_movement": (
                    "request_count, it_tokens_sum, ot_tokens_sum, offered_request_count and "
                    "missing_token_request_count move with the same account offset"
                ),
                "p99": P99_DEFINITION,
                "busiest_set": "ceil(n/100) minutes by value descending, ties to the earlier minute",
                "expected_groups": [list(item) for item in expected_groups(spec, layout)],
                "real_periods": list(real_periods(spec, layout)),
            },
            "real_statistics": real_rows,
            "validation_reference": reference,
            "resources": {
                "projected_temp_bytes": projected,
                "projected_temp_limit_bytes": self.projected_temp_limit_bytes,
                "projection": "fixed allowance plus per-row coefficient; rotation queries aggregate to at most one row per minute",
            },
            "output_schema": {"vectors": VECTOR_SCHEMA.to_string(), "statistics": STATISTICS_SCHEMA.to_string()},
            "implementation": {
                "fingerprint_sha256": implementation_fingerprint(),
                "python": f"{sys.version_info.major}.{sys.version_info.minor}",
                "duckdb": duckdb.__version__,
                "pyarrow": pa.__version__,
            },
        }
        return json.loads(json.dumps(identity, default=runner._json_default))

    def write_real_vectors(self, path: Path) -> None:
        """Write the real (unshifted) vectors once per session; content is deterministic."""
        records = []
        for scenario, vectors in self.real.items():
            name = "real" if scenario == PRIMARY else "real_cap163840"
            records.extend(_period_records(name, self.layout, vectors, real_periods(self.spec, self.layout)))
        vectors_table, statistics_table = build_tables(records, draw_index=-1, start=self.spec.start, layout=self.layout)
        temporary = path.with_name(f".{path.name}.tmp")
        pq.write_table(vectors_table, temporary, compression="zstd")
        runner._fsync_file(temporary)
        temporary.replace(path)

    # -- draws --------------------------------------------------------------------
    def compute_records(
        self, connection: duckdb.DuckDBPyConnection, draw_index: int
    ) -> list[tuple[str, str, MeasureVectors, dict[str, Any]]]:
        offsets = make_offsets(self.account_order, master_seed=self.spec.master_seed, draw_index=draw_index,
                               spec=self.spec, layout=self.layout)
        self._register_offsets(connection, offsets)
        records = []
        for name in self.spec.experiments:
            definition = EXPERIMENTS[name]
            vectors = rotate_measures(
                connection, self.sources, self.spec, self.layout, transform=definition.transform,
                fixed=definition.fixed, scenario=definition.scenario, include_offered=definition.offered,
            )
            records.extend(_period_records(name, self.layout, vectors, period_labels(self.spec, self.layout, name)))
        return records

    def compute_draw(
        self, connection: duckdb.DuckDBPyConnection, identity: dict[str, Any], draw_index: int
    ) -> tuple[pa.Table, pa.Table]:
        records = self.compute_records(connection, draw_index)
        return build_tables(records, draw_index=draw_index, start=self.spec.start, layout=self.layout)

    def validate_tables(
        self, vectors: pa.Table, statistics: pa.Table, *, draw_index: int, identity: dict[str, Any]
    ) -> dict[str, Any]:
        return validate_tables(vectors, statistics, draw_index=draw_index, identity=identity)


# ---------------------------------------------------------------------------
# Validation (identity-driven, so status --verify needs no data access)
# ---------------------------------------------------------------------------


def _fail(message: str) -> None:
    raise runner.CheckpointValidationError(message)


def _layout_from_identity(identity: dict[str, Any]) -> Layout:
    window = identity["window"]
    regime = identity["regime_partition"]
    return Layout(
        minutes=window["minutes"],
        days=window["days"],
        week_minutes=WEEK_DAYS * window["day_minutes"],
        weeks=window["weeks"],
        pre_minutes=None if regime is None else regime["minutes"]["pre"],
        transition_minutes=None if regime is None else regime["minutes"]["transition"],
        post_minutes=None if regime is None else regime["minutes"]["post"],
    )


def validate_tables(vectors: pa.Table, statistics: pa.Table, *, draw_index: int, identity: dict[str, Any]) -> dict[str, Any]:
    """Semantic validation of one draw: schema, grid, recomputed statistics and exact conservation."""
    if not vectors.schema.equals(VECTOR_SCHEMA, check_metadata=False):
        _fail("vector schema differs from the expected schema")
    if not statistics.schema.equals(STATISTICS_SCHEMA, check_metadata=False):
        _fail("statistics schema differs from the expected schema")
    layout = _layout_from_identity(identity)
    groups = [tuple(item) for item in identity["methodology"]["expected_groups"]]
    definitions = {item["name"]: item for item in identity["methodology"]["experiments"]}
    summaries = identity["derivative_summaries"]
    reference = identity["validation_reference"]
    start_us = int((datetime.fromisoformat(identity["window"]["start_inclusive"]) - datetime(1970, 1, 1)).total_seconds()) * 1_000_000

    if statistics.num_rows != len(groups):
        _fail("statistics table does not have one row per expected vector")
    if not all(value == draw_index for value in vectors.column("draw_index").to_pylist()):
        _fail("vector row has the wrong draw_index")
    experiments = vectors.column("experiment").to_pylist()
    periods = vectors.column("period").to_pylist()
    minute_us = vectors.column("minute_start").cast(pa.int64()).to_numpy()
    columns = {name: vectors.column(name).to_pylist() for name in VECTOR_SCHEMA.names[4:]}
    position = 0
    rebuilt: dict[tuple[str, str], MeasureVectors] = {}
    for key in groups:
        first, last = period_range(layout, key[1])
        count = last - first
        end = position + count
        if end > len(experiments) or set(experiments[position:end]) != {key[0]} or set(periods[position:end]) != {key[1]}:
            _fail(f"vector rows for {key} are missing, misordered or mislabeled")
        expected_minutes = start_us + np.arange(first, last, dtype=np.int64) * 60_000_000
        if not np.array_equal(minute_us[position:end], expected_minutes):
            _fail(f"{key} minute grid is not the exact normalized window")
        offered = columns["offered_request_count"][position:end]
        missing = columns["missing_token_request_count"][position:end]
        has_offered = definitions[key[0]]["offered"]
        if has_offered and (None in offered or None in missing):
            _fail(f"{key} is missing companion offered-demand values")
        if not has_offered and any(value is not None for value in offered + missing):
            _fail(f"{key} must not carry offered-demand values")
        if None in columns["request_count"][position:end] or None in columns["it_tokens_sum"][position:end] or None in columns["ot_tokens_sum"][position:end]:
            _fail(f"{key} has null workload values")
        rebuilt[key] = MeasureVectors(
            columns["request_count"][position:end],
            columns["it_tokens_sum"][position:end],
            columns["ot_tokens_sum"][position:end],
            offered if has_offered else None,
            missing if has_offered else None,
        )
        position = end
    if position != len(experiments):
        _fail("vector table has unexpected extra rows")

    statistic_rows = statistics.to_pylist()
    for key, row in zip(groups, statistic_rows):
        if (row["experiment"], row["period"]) != key or row["draw_index"] != draw_index:
            _fail("statistics rows are not in the expected order")
        recomputed = vector_metrics(rebuilt[key], layout.transition_range if key[1] == "full" else None)
        if recomputed != {name: row[name] for name in METRIC_FIELDS}:
            _fail(f"stored statistics for {key} differ from recomputed values")

    for key, vectors_ in rebuilt.items():
        experiment, period = key
        definition = definitions[experiment]
        scenario = definition["scenario"]
        totals = _totals(vectors_)
        if period == "full":
            expected = summaries[scenario]
            if (totals["request_count"], totals["input_tokens"], totals["output_tokens"]) != (
                expected["request_count"], expected["input_tokens"], expected["output_tokens"]
            ):
                _fail(f"{key} failed global conservation")
            if definition["offered"] and (totals["offered_request_count"], totals["missing_token_request_count"]) != (
                summaries["offered"]["offered_request_count"], summaries["offered"]["missing_token_request_count"]
            ):
                _fail(f"{key} failed offered-demand conservation")
        else:
            _check_period_totals(key, totals, reference[scenario]["period_totals"][period], definition["offered"])
        if definition["transform"] == "within_week" and period == "full":
            weekly = [rebuilt[(experiment, label)] for (name, label) in groups if name == experiment and label != "full"]
            for attribute in ("request_count", "it_tokens", "ot_tokens", "offered_request_count", "missing_token_request_count"):
                joined = [value for part in weekly for value in (getattr(part, attribute) or [])]
                if (getattr(vectors_, attribute) or []) != joined:
                    _fail("within-week blocks do not recombine to the full vector")
        if definition["transform"] == "regime_whole_day" and period == "full":
            for interval in ("pre_transition", "post_transition"):
                first, last = period_range(layout, interval)
                _check_period_totals((experiment, interval), _totals(vectors_.sliced(first, last)),
                                     reference[scenario]["period_totals"][interval], definition["offered"])
            first, last = period_range(layout, "transition_day")
            part = vectors_.sliced(first, last)
            expected_hash = reference[scenario]["transition_day_sha256" if definition["offered"] else "transition_day_tokens_sha256"]
            if _vector_hash(part) != expected_hash:
                _fail(f"{key} did not hold the transition day exactly at its original timestamps")
    return {
        "vector_rows": len(experiments),
        "statistics_rows": len(statistic_rows),
        "full_vector_conservation": "exact",
        "period_conservation": "exact",
        "statistics_recomputed_from_vectors": "exact",
        "transition_day_fixed": "exact" if layout.transition_range is not None else "not_applicable",
    }


def _check_period_totals(key: tuple[str, str], totals: dict[str, Any], expected: dict[str, Any], offered: bool) -> None:
    fields = ["request_count", "input_tokens", "output_tokens"] + (
        ["offered_request_count", "missing_token_request_count"] if offered else []
    )
    if any(totals[name] != expected[name] for name in fields):
        _fail(f"{key} failed per-period conservation against the real vector")


# ---------------------------------------------------------------------------
# Runner glue
# ---------------------------------------------------------------------------


def run(
    engine: ExpandedRotationEngine,
    config: runner.RunnerConfig,
    run_directory: Path,
    *,
    target_draws: int,
    **options: Any,
) -> dict[str, Any]:
    """Run or resume a B3 window through the shared checkpointed runner, then save the real vectors."""
    result = runner.run_checkpointed_rotation(config, run_directory, target_draws=target_draws, engine=engine, **options)
    if engine.real:
        engine.write_real_vectors(Path(run_directory) / REAL_VECTOR_FILE)
    return result


def read_status(run_directory: Path, *, verify: bool = False) -> dict[str, Any]:
    return runner.read_run_status(run_directory, verify=verify, validator=validate_tables)
