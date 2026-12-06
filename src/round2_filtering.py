"""Step 5 B2: local token filtering and account-minute aggregation of round-2 blocks.

Reads only the six validated, immutable round-2 block sources (Step 5 B1).  For
each block, sequentially and in checkpointed form, it writes:

* ``combined_account_minute.parquet`` -- one sparse row per valid account and
  normalized minute with offered/missingness counters and the included counts,
  exact BIGINT token sums and maxima of *both* approved input-cap scenarios
  (single aggregation pass per day; account-minutes never cross days);
* ``offered_account_minute_demand.parquet`` and
  ``<scenario>_account_minute_tokens.parquet`` -- derivatives with exactly the
  round-1 Step 2 schemas (``src.dataset_catalog.aggregate_filtered_token_scenarios``);
* ``minute_grid.parquet`` -- the complete observation-minute grid (every minute
  of the block, zeros included);
* ``accounting.json`` -- exact request-level accounting computed from the source.

Approved token treatment (unchanged from round 1): a request is eligible when
its account is nonblank and both ``it`` and ``ot`` are non-null, finite,
non-negative and integer-valued.  A scenario cap excludes a request whose own
``it`` exceeds the cap (exclusion, not clipping; never applied to aggregates).
``ct``, ``ttft`` and ``completed_at`` are never filters; ``ct`` nulls stay null
(unknown), never zero.  Outputs are never capped.  Nothing is imputed.  The
immutable sources are only read.

Checkpointing: each block is built in a temporary directory, validated, given a
manifest and ``COMPLETE.json`` (file checksums), then atomically renamed to
``blocks/<id>``.  On restart a verified block is reused; an unverifiable or
partial one is quarantined.  Completion is established from files only.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import socket
import sys
import threading
import time
import traceback
from typing import Any, Callable, Mapping, Sequence
import uuid

from decimal import Decimal
from fractions import Fraction

import duckdb
import psutil
import pyarrow.parquet as pq

from src.checkpointed_rotation import _directory_bytes, _utc_now, atomic_write_json, measured_peak_rss_bytes, sha256_file

FORMAT_VERSION = 1
SCENARIOS: dict[str, int] = {"primary_cap_131072": 131072, "sensitivity_cap_163840": 163840}
PREFIX = {"primary_cap_131072": "c131", "sensitivity_cap_163840": "c163"}
VALID_ACCOUNT = "user_id IS NOT NULL AND length(trim(user_id)) > 0"
TEMPORARY_PREFIX = ".tmp-"
QUARANTINE = "quarantine"
BLOCK_FILES = (
    "combined_account_minute.parquet",
    "offered_account_minute_demand.parquet",
    "primary_cap_131072_account_minute_tokens.parquet",
    "sensitivity_cap_163840_account_minute_tokens.parquet",
    "minute_grid.parquet",
    "accounting.json",
)
OFFERED_SCHEMA = (
    ("chute_id", "string"), ("user_id", "string"), ("rehash_round", "int32"), ("minute_start", "timestamp[us]"),
    ("offered_request_count", "int64"), ("jointly_valid_token_requests", "int64"), ("jointly_missing_it_ot_requests", "int64"),
    ("it_only_missing_requests", "int64"), ("ot_only_missing_requests", "int64"), ("ct_missing_value_requests", "int64"),
    ("ct_known_value_requests", "int64"), ("ct_tokens_sum", "double"),
)
SCENARIO_SCHEMA = (
    ("chute_id", "string"), ("user_id", "string"), ("rehash_round", "int32"), ("minute_start", "timestamp[us]"),
    ("request_count", "int64"), ("it_tokens_sum", "double"), ("ot_tokens_sum", "double"), ("ct_tokens_sum", "double"),
    ("it_max_valid_request_tokens", "double"), ("ot_max_valid_request_tokens", "double"),
    ("ct_known_value_requests", "int64"), ("ct_missing_value_requests", "int64"),
)
EXCLUSION_REASONS = ("invalid_account", "missing_it_or_ot", "non_finite_it_or_ot", "negative_it_or_ot", "non_integer_it_or_ot", "input_above_cap")


def _valid(field_name: str) -> str:
    return f"({field_name} IS NOT NULL AND isfinite({field_name}) AND {field_name} >= 0 AND {field_name} = floor({field_name}))"


TOKEN_VALID = f"(({VALID_ACCOUNT}) AND {_valid('it')} AND {_valid('ot')})"
JOINT_VALID_VALUES = f"({_valid('it')} AND {_valid('ot')})"


def _included(cap: int) -> str:
    return f"({TOKEN_VALID} AND it <= {int(cap)})"


def _lit(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _big(field_name: str, predicate: str) -> str:
    # CASE keeps CAST away from invalid values (DuckDB evaluates CAST before FILTER).
    return f"sum(CASE WHEN {predicate} THEN CAST({field_name} AS BIGINT) END)"


def _reason(cap: int) -> str:
    return f"""CASE
        WHEN NOT ({VALID_ACCOUNT}) THEN 'invalid_account'
        WHEN it IS NULL OR ot IS NULL THEN 'missing_it_or_ot'
        WHEN NOT isfinite(it) OR NOT isfinite(ot) THEN 'non_finite_it_or_ot'
        WHEN it < 0 OR ot < 0 THEN 'negative_it_or_ot'
        WHEN it != floor(it) OR ot != floor(ot) THEN 'non_integer_it_or_ot'
        WHEN it > {int(cap)} THEN 'input_above_cap'
        ELSE 'included' END"""


def implementation_fingerprint() -> str:
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def order_statistic(values: Sequence[float], q: float) -> float:
    """Approved convention: ascending x_(ceil(q n)), one-based (p99 of 60,480 minutes is x_(59876))."""
    ordered = sorted(values)
    n = len(ordered)
    if n == 0:
        raise ValueError("no values")
    k = max(1, math.ceil(n * Fraction(str(q))))
    return ordered[k - 1]


def busiest_count(n_minutes: int) -> int:
    """Busiest-1% set size used in round 1: ceil(n/100) (= n - ceil(0.99 n) + 1 for these n)."""
    return (n_minutes + 99) // 100


def busiest_minutes(minutes: Sequence[datetime], values: Sequence[float], n: int | None = None) -> list[datetime]:
    """Deterministic ranking: larger value first, ties broken by earlier minute."""
    order = sorted(range(len(minutes)), key=lambda i: (-values[i], minutes[i]))
    return [minutes[i] for i in order[: busiest_count(len(minutes)) if n is None else n]]


@dataclass
class B2Block:
    block_id: str
    start: datetime
    end: datetime
    source_path: Path
    source_sha256: str
    source_rows: int
    source_it_valid_sum: int | None = None  # B1 validation total, checked when given
    source_ot_valid_sum: int | None = None

    @property
    def days(self) -> list[datetime]:
        count = (self.end - self.start) // timedelta(days=1)
        return [self.start + timedelta(days=i) for i in range(count)]

    @property
    def minutes(self) -> int:
        return int((self.end - self.start).total_seconds() // 60)


@dataclass
class B2Config:
    chute_id: str
    rehash_round: int
    blocks: list[B2Block]
    acquisition_plan_sha256: str
    acquisition_run_identity_sha256: str
    duckdb_memory_limit: str = "2GB"
    duckdb_threads: int = 1
    duckdb_max_temp: str = "30GB"
    temp_hard_bytes: int = 30_000_000_000
    projected_temp_subdivision_bytes: int = 27_000_000_000
    projected_temp_bytes_per_source_row: float = 125.0  # round-1 Step 2: 12.90 GiB scratch / 103.4M rows (staged design)
    rss_review_bytes: int = 4 * 2**30
    rss_hard_bytes: int = 6 * 2**30
    block_timeout_seconds: float = 7200.0
    sample_interval_seconds: float = 1.0
    verify_source_checksums: bool = True
    machine_gate: Callable[[B2Block], tuple[dict[str, Any], list[str]]] | None = None
    rss_reader: Callable[[], int] = lambda: psutil.Process().memory_info().rss
    pressure_reader: Callable[[], int | None] | None = None
    fault_hook: Callable[[str, str], None] = lambda stage, block_id: None


class B2Error(RuntimeError):
    pass


class B2ResourceStop(B2Error):
    pass


class B2ValidationError(B2Error):
    pass


class _Monitor:
    def __init__(self, config: B2Config, temp_directory: Path):
        self.config, self.temp_directory = config, temp_directory
        self.connection: duckdb.DuckDBPyConnection | None = None
        self.reason: str | None = None
        self.peak_rss = 0
        self.peak_temp = 0
        self.peak_pressure: int | None = None
        self.started = time.monotonic()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="b2-monitor")

    def check(self) -> None:
        rss = int(self.config.rss_reader())
        temp = _directory_bytes(self.temp_directory) if self.temp_directory.exists() else 0
        self.peak_rss, self.peak_temp = max(self.peak_rss, rss), max(self.peak_temp, temp)
        if self.config.pressure_reader is not None:
            level = self.config.pressure_reader()
            if level is not None:
                self.peak_pressure = level if self.peak_pressure is None else max(self.peak_pressure, level)
        reason = None
        if rss > self.config.rss_hard_bytes:
            reason = f"process RSS {rss} exceeded hard stop {self.config.rss_hard_bytes}"
        elif temp > self.config.temp_hard_bytes:
            reason = f"DuckDB temporary bytes {temp} exceeded {self.config.temp_hard_bytes}"
        elif time.monotonic() - self.started > self.config.block_timeout_seconds:
            reason = f"block exceeded {self.config.block_timeout_seconds} s"
        if reason and self.reason is None:
            self.reason = reason
            if self.connection is not None:
                try:
                    self.connection.interrupt()
                except duckdb.Error:
                    pass

    def raise_if_tripped(self) -> None:
        self.check()
        if self.reason:
            raise B2ResourceStop(self.reason)

    def _loop(self) -> None:
        while not self._stop.wait(self.config.sample_interval_seconds):
            self.check()

    def start(self) -> None:
        self.check()
        self._thread.start()

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        if self._thread.ident is not None:
            self._thread.join(timeout=10)
        self.check()
        return {
            "sampled_peak_rss_bytes": self.peak_rss,
            "measured_lifetime_peak_rss_bytes": measured_peak_rss_bytes(),
            "sampled_peak_duckdb_temp_bytes": self.peak_temp,
            "sampled_peak_memory_pressure_level": self.peak_pressure,
            "elapsed_seconds": time.monotonic() - self.started,
            "notes": "RSS, temp and pressure are sampled once per interval; ru_maxrss is the process lifetime peak.",
        }


def _connect(config: B2Config, temp_directory: Path) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute(f"SET threads = {int(config.duckdb_threads)}")
    connection.execute(f"SET memory_limit = '{config.duckdb_memory_limit}'")
    connection.execute("SET temp_directory = ?", [str(temp_directory)])
    connection.execute(f"SET max_temp_directory_size = '{config.duckdb_max_temp}'")
    return connection


def _scope(block: B2Block, config: B2Config) -> str:
    return (
        f"chute_id = {_lit(config.chute_id)} AND rehash_round = {int(config.rehash_round)} "
        f"AND started_at >= TIMESTAMP {_lit(block.start.isoformat(sep=' '))} AND started_at < TIMESTAMP {_lit(block.end.isoformat(sep=' '))}"
    )


def _int(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, Decimal)) or (isinstance(value, float) and value.is_integer()):
        return int(value)
    return value


def source_accounting(connection: duckdb.DuckDBPyConnection, block: B2Block, config: B2Config) -> dict[str, Any]:
    """Exact request-level accounting from the immutable source (two scans: per day, distinct accounts)."""
    src = f"read_parquet({_lit(str(block.source_path))})"
    scenario_columns = []
    for scenario, cap in SCENARIOS.items():
        p = PREFIX[scenario]
        inc = _included(cap)
        scenario_columns += [
            f"count(*) FILTER (WHERE {inc}) AS {p}_included_requests",
            f"{_big('it', inc)} AS {p}_included_it_tokens",
            f"{_big('ot', inc)} AS {p}_included_ot_tokens",
        ]
        scenario_columns += [f"count(*) FILTER (WHERE ({_reason(cap)}) = '{reason}') AS {p}_excluded_{reason}" for reason in EXCLUSION_REASONS]
    rows = connection.execute(
        f"""
        SELECT date_trunc('day', started_at) AS day,
               count(*) AS offered_requests,
               count(*) FILTER (WHERE {VALID_ACCOUNT}) AS valid_account_requests,
               count(*) FILTER (WHERE NOT ({VALID_ACCOUNT})) AS invalid_account_requests,
               count(*) FILTER (WHERE {TOKEN_VALID}) AS recorded_token_requests,
               {_big('it', TOKEN_VALID)} AS recorded_it_tokens,
               {_big('ot', TOKEN_VALID)} AS recorded_ot_tokens,
               count(*) FILTER (WHERE it IS NULL AND ot IS NULL) AS jointly_missing_it_ot_requests,
               count(*) FILTER (WHERE it IS NULL AND ot IS NOT NULL) AS it_only_missing_requests,
               count(*) FILTER (WHERE it IS NOT NULL AND ot IS NULL) AS ot_only_missing_requests,
               count(*) FILTER (WHERE ct IS NULL) AS ct_missing_requests,
               count(*) FILTER (WHERE ct IS NOT NULL) AS ct_known_requests,
               count(*) FILTER (WHERE ttft IS NULL) AS ttft_missing_requests,
               count(*) FILTER (WHERE completed_at IS NULL) AS completed_at_missing_requests,
               count(*) FILTER (WHERE {VALID_ACCOUNT} AND it IS NULL AND ot IS NULL) AS valid_account_jointly_missing_requests,
               count(*) FILTER (WHERE {VALID_ACCOUNT} AND ttft IS NULL) AS valid_account_ttft_missing_requests,
               count(*) FILTER (WHERE {VALID_ACCOUNT} AND completed_at IS NULL) AS valid_account_completed_at_missing_requests,
               {", ".join(scenario_columns)}
        FROM {src} WHERE {_scope(block, config)}
        GROUP BY 1 ORDER BY 1
        """
    ).fetchall()
    names = [d[0] for d in connection.description]
    days = []
    for row in rows:
        record = {name: _int(value) for name, value in zip(names, row)}
        record["day"] = row[0].isoformat(sep=" ")
        days.append(record)
    if len(days) != len(block.days) or [d["day"] for d in days] != [d.isoformat(sep=" ") for d in block.days]:
        raise B2ValidationError(f"block {block.block_id}: source does not cover every day")
    zero_days = [d["day"] for d in days if d["offered_requests"] == 0]
    if zero_days:
        raise B2ValidationError(f"block {block.block_id}: zero-request days {zero_days}")
    totals = {key: sum(d[key] or 0 for d in days) for key in names if key != "day"}
    distinct = connection.execute(
        f"""
        SELECT count(DISTINCT user_id) FILTER (WHERE {VALID_ACCOUNT}),
               count(DISTINCT user_id) FILTER (WHERE {TOKEN_VALID}),
               {", ".join(f"count(DISTINCT user_id) FILTER (WHERE {_included(cap)})" for cap in SCENARIOS.values())},
               count(*), min(started_at), max(started_at)
        FROM {src} WHERE {_scope(block, config)}
        """
    ).fetchone()
    scoped_total = connection.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    accounting = {
        "days": days,
        "totals": totals,
        "distinct_offered_valid_accounts": int(distinct[0]),
        "distinct_recorded_token_accounts": int(distinct[1]),
        **{f"{PREFIX[s]}_distinct_eligible_accounts": int(distinct[2 + i]) for i, s in enumerate(SCENARIOS)},
        "scoped_rows": int(distinct[2 + len(SCENARIOS)]),
        "file_rows": int(scoped_total),
        "minimum_started_at": str(distinct[3 + len(SCENARIOS)]),
        "maximum_started_at": str(distinct[4 + len(SCENARIOS)]),
    }
    for s in SCENARIOS:
        p = PREFIX[s]
        accounting[f"{p}_accounts_without_eligible_workload"] = accounting["distinct_offered_valid_accounts"] - accounting[f"{p}_distinct_eligible_accounts"]
    return accounting


def _combined_select(block: B2Block, config: B2Config, day: datetime) -> str:
    parts = [
        "chute_id", "user_id", "rehash_round", "date_trunc('minute', started_at) AS minute_start",
        "count(*) AS offered_request_count",
        f"count(*) FILTER (WHERE {JOINT_VALID_VALUES}) AS jointly_valid_token_requests",
        "count(*) FILTER (WHERE it IS NULL AND ot IS NULL) AS jointly_missing_it_ot_requests",
        "count(*) FILTER (WHERE it IS NULL AND ot IS NOT NULL) AS it_only_missing_requests",
        "count(*) FILTER (WHERE it IS NOT NULL AND ot IS NULL) AS ot_only_missing_requests",
        f"count(*) FILTER (WHERE it IS NOT NULL AND ot IS NOT NULL AND NOT {JOINT_VALID_VALUES}) AS invalid_token_value_requests",
        "count(*) FILTER (WHERE ct IS NULL) AS ct_missing_value_requests",
        "count(*) FILTER (WHERE ct IS NOT NULL) AS ct_known_value_requests",
        "sum(CAST(ct AS DOUBLE)) AS ct_tokens_sum",
        "count(*) FILTER (WHERE ttft IS NULL) AS ttft_missing_requests",
        "count(*) FILTER (WHERE completed_at IS NULL) AS completed_at_missing_requests",
        f"count(*) FILTER (WHERE {JOINT_VALID_VALUES} AND ttft IS NULL) AS recorded_ttft_missing_requests",
        f"{_big('it', JOINT_VALID_VALUES)} AS recorded_it_tokens",
        f"{_big('ot', JOINT_VALID_VALUES)} AS recorded_ot_tokens",
        f"max(CASE WHEN {JOINT_VALID_VALUES} THEN CAST(it AS BIGINT) END) AS recorded_it_max",
        f"max(CASE WHEN {JOINT_VALID_VALUES} THEN CAST(ot AS BIGINT) END) AS recorded_ot_max",
    ]
    for scenario, cap in SCENARIOS.items():
        p = PREFIX[scenario]
        inc = f"({JOINT_VALID_VALUES} AND it <= {int(cap)})"
        parts += [
            f"count(*) FILTER (WHERE {inc}) AS {p}_request_count",
            f"{_big('it', inc)} AS {p}_it_tokens",
            f"{_big('ot', inc)} AS {p}_ot_tokens",
            f"max(CASE WHEN {inc} THEN CAST(it AS BIGINT) END) AS {p}_it_max",
            f"max(CASE WHEN {inc} THEN CAST(ot AS BIGINT) END) AS {p}_ot_max",
            f"sum(CASE WHEN {inc} THEN CAST(ct AS DOUBLE) END) AS {p}_ct_tokens_sum",
            f"count(*) FILTER (WHERE {inc} AND ct IS NOT NULL) AS {p}_ct_known_value_requests",
            f"count(*) FILTER (WHERE {inc} AND ct IS NULL) AS {p}_ct_missing_value_requests",
        ]
    end = day + timedelta(days=1)
    return (
        f"SELECT {', '.join(parts)} FROM read_parquet({_lit(str(block.source_path))}) "
        f"WHERE {_scope(block, config)} AND {VALID_ACCOUNT} "
        f"AND started_at >= TIMESTAMP {_lit(day.isoformat(sep=' '))} AND started_at < TIMESTAMP {_lit(end.isoformat(sep=' '))} "
        f"GROUP BY chute_id, user_id, rehash_round, date_trunc('minute', started_at)"
    )


def build_block_derivatives(connection: duckdb.DuckDBPyConnection, block: B2Block, config: B2Config, directory: Path, monitor: _Monitor | None = None) -> dict[str, Any]:
    """Write all block files into ``directory``; returns per-stage timings."""
    timings: dict[str, float] = {}
    parts_dir = directory / "combined_parts"
    parts_dir.mkdir()
    started = time.monotonic()
    for index, day in enumerate(block.days):
        connection.execute(f"COPY ({_combined_select(block, config, day)}) TO {_lit(str(parts_dir / f'day_{index:02d}.parquet'))} (FORMAT PARQUET, COMPRESSION ZSTD)")
        if monitor is not None:
            monitor.raise_if_tripped()
        config.fault_hook("after_day", block.block_id)
    combined = directory / "combined_account_minute.parquet"
    connection.execute(
        f"COPY (SELECT * FROM read_parquet({_lit(str(parts_dir / '*.parquet'))}) ORDER BY user_id, minute_start) TO {_lit(str(combined))} (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    shutil.rmtree(parts_dir)
    timings["combined_seconds"] = time.monotonic() - started
    if monitor is not None:
        monitor.raise_if_tripped()
    c = _lit(str(combined))
    started = time.monotonic()
    connection.execute(
        f"""COPY (SELECT chute_id, user_id, rehash_round, minute_start, offered_request_count, jointly_valid_token_requests,
                     jointly_missing_it_ot_requests, it_only_missing_requests, ot_only_missing_requests,
                     ct_missing_value_requests, ct_known_value_requests, ct_tokens_sum
              FROM read_parquet({c}))
            TO {_lit(str(directory / 'offered_account_minute_demand.parquet'))} (FORMAT PARQUET, COMPRESSION ZSTD)"""
    )
    for scenario in SCENARIOS:
        p = PREFIX[scenario]
        connection.execute(
            f"""COPY (SELECT chute_id, user_id, rehash_round, minute_start,
                         {p}_request_count AS request_count,
                         CAST({p}_it_tokens AS DOUBLE) AS it_tokens_sum,
                         CAST({p}_ot_tokens AS DOUBLE) AS ot_tokens_sum,
                         {p}_ct_tokens_sum AS ct_tokens_sum,
                         CAST({p}_it_max AS DOUBLE) AS it_max_valid_request_tokens,
                         CAST({p}_ot_max AS DOUBLE) AS ot_max_valid_request_tokens,
                         {p}_ct_known_value_requests AS ct_known_value_requests,
                         {p}_ct_missing_value_requests AS ct_missing_value_requests
                  FROM read_parquet({c}) WHERE {p}_request_count > 0)
                TO {_lit(str(directory / f'{scenario}_account_minute_tokens.parquet'))} (FORMAT PARQUET, COMPRESSION ZSTD)"""
        )
    timings["derivative_seconds"] = time.monotonic() - started
    started = time.monotonic()
    scenario_sums = ", ".join(
        f"sum({PREFIX[s]}_request_count) AS {PREFIX[s]}_requests, count(*) FILTER (WHERE {PREFIX[s]}_request_count > 0) AS {PREFIX[s]}_accounts, "
        f"sum({PREFIX[s]}_it_tokens) AS {PREFIX[s]}_it_tokens, sum({PREFIX[s]}_ot_tokens) AS {PREFIX[s]}_ot_tokens"
        for s in SCENARIOS
    )
    grid_scenarios = ", ".join(
        f"coalesce(t.{PREFIX[s]}_requests, 0) AS {PREFIX[s]}_requests, coalesce(t.{PREFIX[s]}_accounts, 0) AS {PREFIX[s]}_accounts, "
        f"coalesce(t.{PREFIX[s]}_it_tokens, 0) AS {PREFIX[s]}_it_tokens, coalesce(t.{PREFIX[s]}_ot_tokens, 0) AS {PREFIX[s]}_ot_tokens"
        for s in SCENARIOS
    )
    connection.execute(
        f"""COPY (
            WITH grid AS (SELECT minute_start FROM generate_series(TIMESTAMP {_lit(block.start.isoformat(sep=' '))},
                         TIMESTAMP {_lit(block.end.isoformat(sep=' '))} - INTERVAL 1 MINUTE, INTERVAL 1 MINUTE) AS g(minute_start)),
            t AS (SELECT minute_start, sum(offered_request_count) AS offered_requests, count(*) AS offered_accounts,
                         sum(jointly_missing_it_ot_requests) AS jointly_missing_it_ot_requests,
                         sum(it_only_missing_requests + ot_only_missing_requests + invalid_token_value_requests) AS other_invalid_token_requests,
                         sum(ttft_missing_requests) AS ttft_missing_requests, sum(completed_at_missing_requests) AS completed_at_missing_requests,
                         sum(jointly_valid_token_requests) AS recorded_requests, count(*) FILTER (WHERE jointly_valid_token_requests > 0) AS recorded_accounts,
                         sum(recorded_it_tokens) AS recorded_it_tokens, sum(recorded_ot_tokens) AS recorded_ot_tokens, {scenario_sums}
                  FROM read_parquet({c}) GROUP BY minute_start)
            SELECT grid.minute_start, coalesce(t.offered_requests, 0) AS offered_requests, coalesce(t.offered_accounts, 0) AS offered_accounts,
                   coalesce(t.jointly_missing_it_ot_requests, 0) AS jointly_missing_it_ot_requests,
                   coalesce(t.other_invalid_token_requests, 0) AS other_invalid_token_requests,
                   coalesce(t.ttft_missing_requests, 0) AS ttft_missing_requests, coalesce(t.completed_at_missing_requests, 0) AS completed_at_missing_requests,
                   coalesce(t.recorded_requests, 0) AS recorded_requests, coalesce(t.recorded_accounts, 0) AS recorded_accounts,
                   coalesce(t.recorded_it_tokens, 0) AS recorded_it_tokens, coalesce(t.recorded_ot_tokens, 0) AS recorded_ot_tokens, {grid_scenarios}
            FROM grid LEFT JOIN t USING (minute_start) ORDER BY grid.minute_start)
          TO {_lit(str(directory / 'minute_grid.parquet'))} (FORMAT PARQUET, COMPRESSION ZSTD)"""
    )
    timings["minute_grid_seconds"] = time.monotonic() - started
    return timings


def _schema_pairs(path: Path) -> list[tuple[str, str]]:
    schema = pq.read_schema(path)
    return [(f.name, str(f.type)) for f in schema]


def validate_block(connection: duckdb.DuckDBPyConnection, block: B2Block, directory: Path, accounting: Mapping[str, Any]) -> dict[str, Any]:
    """Exact source-to-derivative conservation; raises on any mismatch."""
    t = accounting["totals"]
    checks: dict[str, Any] = {}

    def require(name: str, ok: bool, detail: Any = None) -> None:
        checks[name] = {"ok": bool(ok), "detail": detail}
        if not ok:
            raise B2ValidationError(f"block {block.block_id}: {name} failed ({detail})")

    require("file_rows_equal_source_manifest", accounting["file_rows"] == block.source_rows, (accounting["file_rows"], block.source_rows))
    require("scope_covers_every_row", accounting["scoped_rows"] == accounting["file_rows"], (accounting["scoped_rows"], accounting["file_rows"]))
    require("offered_equals_day_sum", t["offered_requests"] == accounting["scoped_rows"])
    if block.source_it_valid_sum is not None:
        require("recorded_it_equals_b1_validation", t["recorded_it_tokens"] == block.source_it_valid_sum, (t["recorded_it_tokens"], block.source_it_valid_sum))
    if block.source_ot_valid_sum is not None:
        require("recorded_ot_equals_b1_validation", t["recorded_ot_tokens"] == block.source_ot_valid_sum, (t["recorded_ot_tokens"], block.source_ot_valid_sum))
    for s in SCENARIOS:
        p = PREFIX[s]
        accounted = t[f"{p}_included_requests"] + sum(t[f"{p}_excluded_{r}"] for r in EXCLUSION_REASONS)
        require(f"{p}_every_offered_invocation_accounted", accounted == t["offered_requests"], (accounted, t["offered_requests"]))
        require(f"{p}_cap_exclusions_equal_recorded_minus_included", t[f"{p}_excluded_input_above_cap"] == t["recorded_token_requests"] - t[f"{p}_included_requests"])
    c = _lit(str(directory / "combined_account_minute.parquet"))
    combined = dict(zip(
        ["rows", "accounts", "offered", "missing", "recorded", "recorded_it", "recorded_ot", "dup_keys", "rows_offered_zero", "ttft_missing", "completed_missing"]
        + [f"{PREFIX[s]}_{k}" for s in SCENARIOS for k in ("requests", "it", "ot", "rows", "accounts")],
        connection.execute(
            f"""SELECT count(*), count(DISTINCT user_id), sum(offered_request_count), sum(jointly_missing_it_ot_requests),
                       sum(jointly_valid_token_requests), sum(recorded_it_tokens), sum(recorded_ot_tokens),
                       count(*) - count(DISTINCT (user_id, minute_start)), count(*) FILTER (WHERE offered_request_count = 0),
                       sum(ttft_missing_requests), sum(completed_at_missing_requests),
                       {", ".join(f"sum({PREFIX[s]}_request_count), sum({PREFIX[s]}_it_tokens), sum({PREFIX[s]}_ot_tokens), count(*) FILTER (WHERE {PREFIX[s]}_request_count > 0), count(DISTINCT user_id) FILTER (WHERE {PREFIX[s]}_request_count > 0)" for s in SCENARIOS)}
                FROM read_parquet({c})"""
        ).fetchone(),
    ))
    combined = {k: _int(v) for k, v in combined.items()}
    require("combined_unique_account_minutes", combined["dup_keys"] == 0)
    require("combined_offered_equals_valid_account_requests", combined["offered"] == t["valid_account_requests"])
    require("combined_accounts_equal_source_accounts", combined["accounts"] == accounting["distinct_offered_valid_accounts"])
    require("combined_missing_equals_source", combined["missing"] == t["valid_account_jointly_missing_requests"])
    require("combined_recorded_equals_source", (combined["recorded"], combined["recorded_it"], combined["recorded_ot"]) == (t["recorded_token_requests"], t["recorded_it_tokens"], t["recorded_ot_tokens"]))
    require("combined_ttft_completed_missing_equal_source", (combined["ttft_missing"], combined["completed_missing"]) == (t["valid_account_ttft_missing_requests"], t["valid_account_completed_at_missing_requests"]))
    for s in SCENARIOS:
        p = PREFIX[s]
        require(f"{p}_combined_equals_request_level", (combined[f"{p}_requests"], combined[f"{p}_it"], combined[f"{p}_ot"], combined[f"{p}_accounts"])
                == (t[f"{p}_included_requests"], t[f"{p}_included_it_tokens"], t[f"{p}_included_ot_tokens"], accounting[f"{p}_distinct_eligible_accounts"]))
        path = directory / f"{s}_account_minute_tokens.parquet"
        derived = connection.execute(
            f"""SELECT count(*), sum(request_count), sum(CAST(it_tokens_sum AS HUGEINT)), sum(CAST(ot_tokens_sum AS HUGEINT)), count(DISTINCT user_id),
                       count(*) FILTER (WHERE it_tokens_sum != floor(it_tokens_sum) OR ot_tokens_sum != floor(ot_tokens_sum)),
                       max(it_max_valid_request_tokens), count(*) FILTER (WHERE ct_tokens_sum IS NULL), sum(ct_known_value_requests), sum(ct_missing_value_requests),
                       count(*) FILTER (WHERE request_count <= 0)
                FROM read_parquet({_lit(str(path))})"""
        ).fetchone()
        require(f"{p}_derivative_reproduces_included_totals_exactly",
                (int(derived[0]), int(derived[1]), int(derived[2]), int(derived[3]), int(derived[4]))
                == (combined[f"{p}_rows"], t[f"{p}_included_requests"], t[f"{p}_included_it_tokens"], t[f"{p}_included_ot_tokens"], accounting[f"{p}_distinct_eligible_accounts"]),
                [_int(v) for v in derived[:5]])
        require(f"{p}_derivative_integer_sums", derived[5] == 0)
        require(f"{p}_cap_respected", derived[6] is None or derived[6] <= SCENARIOS[s], derived[6])
        require(f"{p}_no_zero_request_rows", derived[10] == 0)
        require(f"{p}_ct_counters_reconcile", int(derived[8]) + int(derived[9]) == t[f"{p}_included_requests"])
        checks[f"{p}_all_null_ct_account_minutes"] = int(derived[7])
        require(f"{p}_schema_matches_round1", _schema_pairs(path) == list(SCENARIO_SCHEMA), _schema_pairs(path))
    offered = connection.execute(
        f"SELECT count(*), sum(offered_request_count), sum(jointly_missing_it_ot_requests) FROM read_parquet({_lit(str(directory / 'offered_account_minute_demand.parquet'))})"
    ).fetchone()
    require("offered_derivative_reproduces_source", (int(offered[0]), int(offered[1]), int(offered[2])) == (combined["rows"], t["valid_account_requests"], t["valid_account_jointly_missing_requests"]))
    require("offered_schema_matches_round1", _schema_pairs(directory / "offered_account_minute_demand.parquet") == list(OFFERED_SCHEMA))
    grid = connection.execute(
        f"""SELECT count(*), count(DISTINCT minute_start), min(minute_start), max(minute_start), sum(offered_requests), sum(recorded_it_tokens), sum(recorded_ot_tokens),
                   {", ".join(f"sum({PREFIX[s]}_requests), sum({PREFIX[s]}_it_tokens), sum({PREFIX[s]}_ot_tokens), count(*) FILTER (WHERE {PREFIX[s]}_requests = 0)" for s in SCENARIOS)},
                   count(*) FILTER (WHERE offered_requests = 0)
            FROM read_parquet({_lit(str(directory / 'minute_grid.parquet'))})"""
    ).fetchone()
    require("minute_grid_complete", int(grid[0]) == int(grid[1]) == block.minutes and grid[2] == block.start and grid[3] == block.end - timedelta(minutes=1), [str(v) for v in grid[:4]])
    require("minute_grid_offered_and_recorded_conserve", (int(grid[4]), int(grid[5]), int(grid[6])) == (t["valid_account_requests"], t["recorded_it_tokens"], t["recorded_ot_tokens"]))
    for i, s in enumerate(SCENARIOS):
        p = PREFIX[s]
        base = 7 + 4 * i
        require(f"{p}_minute_grid_conserves", (int(grid[base]), int(grid[base + 1]), int(grid[base + 2])) == (t[f"{p}_included_requests"], t[f"{p}_included_it_tokens"], t[f"{p}_included_ot_tokens"]))
        checks[f"{p}_zero_workload_minutes"] = int(grid[base + 3])
    checks["zero_offered_minutes"] = int(grid[-1])
    for day in accounting["days"]:
        for s in SCENARIOS:
            p = PREFIX[s]
            if day[f"{p}_included_requests"] + sum(day[f"{p}_excluded_{r}"] for r in EXCLUSION_REASONS) != day["offered_requests"]:
                raise B2ValidationError(f"block {block.block_id}: day {day['day']} {p} accounting does not conserve")
    checks["per_day_accounting_conserves"] = {"ok": True}
    checks["combined_rows"] = combined["rows"]
    return checks


# --------------------------------------------------------------------------- checkpointed runner


@dataclass
class _Paths:
    root: Path

    @property
    def blocks(self) -> Path:
        return self.root / "blocks"

    @property
    def quarantine(self) -> Path:
        return self.root / QUARANTINE

    @property
    def identity(self) -> Path:
        return self.root / "run_identity.json"

    @property
    def status(self) -> Path:
        return self.root / "run_status.json"

    @property
    def events(self) -> Path:
        return self.root / "events.jsonl"

    @property
    def lock(self) -> Path:
        return self.root / "run.lock"

    @property
    def complete(self) -> Path:
        return self.root / "B2_COMPLETE.json"

    def block(self, block_id: str) -> Path:
        return self.blocks / block_id


def _event(paths: _Paths, record: dict[str, Any]) -> None:
    record = {"at": _utc_now(), **record}
    with paths.events.open("a") as handle:
        handle.write(json.dumps(record, sort_keys=True, default=str) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def run_identity(config: B2Config) -> dict[str, Any]:
    return {
        "format_version": FORMAT_VERSION,
        "kind": "step_5_b2_round2_token_filtering",
        "implementation_fingerprint": implementation_fingerprint(),
        "chute_id": config.chute_id,
        "rehash_round": config.rehash_round,
        "scenarios": SCENARIOS,
        "token_treatment": "eligible: nonblank account; it and ot non-null, finite, non-negative, integer; cap excludes requests with it > cap; ct/ttft/completed_at not filters; ct null kept null; no output cap; no imputation",
        "acquisition_plan_sha256": config.acquisition_plan_sha256,
        "acquisition_run_identity_sha256": config.acquisition_run_identity_sha256,
        "blocks": [{"block_id": b.block_id, "start": b.start.isoformat(sep=" "), "end": b.end.isoformat(sep=" "), "source_sha256": b.source_sha256, "source_rows": b.source_rows} for b in config.blocks],
        "duckdb": {"version": duckdb.__version__, "memory_limit": config.duckdb_memory_limit, "threads": config.duckdb_threads, "max_temp_directory_size": config.duckdb_max_temp},
        "limits": {"temp_hard_bytes": config.temp_hard_bytes, "projected_temp_subdivision_bytes": config.projected_temp_subdivision_bytes,
                   "rss_review_bytes": config.rss_review_bytes, "rss_hard_bytes": config.rss_hard_bytes, "block_timeout_seconds": config.block_timeout_seconds},
        "python": platform.python_version(),
    }


def verify_completed_block(paths: _Paths, block: B2Block, identity_sha: str) -> dict[str, Any]:
    directory = paths.block(block.block_id)
    marker = json.loads((directory / "COMPLETE.json").read_text())
    if marker.get("run_identity_sha256") != identity_sha or marker.get("block_id") != block.block_id:
        raise B2ValidationError(f"block {block.block_id}: completion marker belongs to a different run identity")
    for name, expected in marker["files"].items():
        path = directory / name
        if not path.is_file() or path.stat().st_size != expected["size_bytes"] or sha256_file(path) != expected["sha256"]:
            raise B2ValidationError(f"block {block.block_id}: {name} does not match its completion record")
    return marker


def _quarantine(paths: _Paths, directory: Path, reason: str) -> Path:
    paths.quarantine.mkdir(exist_ok=True)
    target = paths.quarantine / f"{directory.name}-{uuid.uuid4().hex[:8]}"
    directory.rename(target)
    (target / "QUARANTINE_REASON.txt").write_text(reason + "\n")
    _event(paths, {"event": "quarantined", "directory": directory.name, "target": target.name, "reason": reason})
    return target


def run_b2(config: B2Config, run_directory: Path, *, approved_blocks: Sequence[str] | None = None) -> dict[str, Any]:
    """Process approved blocks sequentially; resume-safe; status from files only."""
    paths = _Paths(Path(run_directory))
    paths.root.mkdir(parents=True, exist_ok=True)
    paths.blocks.mkdir(exist_ok=True)
    lock = paths.lock.open("a+")
    try:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as error:
        raise B2Error(f"another session holds {paths.lock}") from error
    session = uuid.uuid4().hex
    identity = run_identity(config)
    try:
        if paths.identity.exists():
            existing = json.loads(paths.identity.read_text())
            if existing != json.loads(json.dumps(identity, default=str)):
                raise B2Error("run directory belongs to an incompatible run identity")
        else:
            atomic_write_json(paths.identity, identity)
        identity_sha = sha256_file(paths.identity)
        wanted = [b for b in config.blocks if approved_blocks is None or b.block_id in approved_blocks]
        _event(paths, {"event": "session_started", "session_id": session, "pid": os.getpid(), "blocks": [b.block_id for b in wanted]})
        for leftover in sorted(paths.blocks.glob(f"{TEMPORARY_PREFIX}*")):
            _quarantine(paths, leftover, "incomplete temporary block directory from an earlier session")
        completed, new = [], []
        state = "running"

        def status(**extra: Any) -> None:
            atomic_write_json(paths.status, {"session_id": session, "pid": os.getpid(), "host": socket.gethostname(), "updated_at": _utc_now(),
                                             "state": state, "completed_blocks": completed, "new_blocks": new, **extra})

        for block in wanted:
            directory = paths.block(block.block_id)
            if directory.exists():
                try:
                    verify_completed_block(paths, block, identity_sha)
                    completed.append(block.block_id)
                    _event(paths, {"event": "block_reused", "block_id": block.block_id})
                    continue
                except (B2ValidationError, OSError, json.JSONDecodeError, KeyError) as error:
                    _quarantine(paths, directory, f"completed block failed verification: {error}")
            status(current_block=block.block_id, current_stage="preflight")
            preflight: dict[str, Any] = {"projected_temp_bytes": int(block.source_rows * config.projected_temp_bytes_per_source_row)}
            if preflight["projected_temp_bytes"] > config.projected_temp_subdivision_bytes:
                state = "stopped_subdivision_required"
                status(current_block=block.block_id, reason=f"projected temp {preflight['projected_temp_bytes']} exceeds subdivision trigger")
                _event(paths, {"event": "stopped", "block_id": block.block_id, "reason": "subdivision_required", "preflight": preflight})
                return {"state": state, "block_id": block.block_id, "preflight": preflight}
            if config.machine_gate is not None:
                machine, failures = config.machine_gate(block)
                preflight["machine"] = machine
                if failures:
                    state = "stopped_preflight"
                    status(current_block=block.block_id, failures=failures)
                    _event(paths, {"event": "stopped", "block_id": block.block_id, "reason": "preflight", "failures": failures, "preflight": preflight})
                    return {"state": state, "block_id": block.block_id, "failures": failures, "preflight": preflight}
            if config.verify_source_checksums:
                actual = sha256_file(block.source_path)
                if actual != block.source_sha256:
                    raise B2ValidationError(f"block {block.block_id}: source checksum {actual} != {block.source_sha256}")
                preflight["source_sha256_verified"] = True
            temporary = paths.blocks / f"{TEMPORARY_PREFIX}{block.block_id}-{uuid.uuid4().hex[:8]}"
            temporary.mkdir()
            duck_temp = temporary / "duckdb-temp"
            _event(paths, {"event": "block_started", "block_id": block.block_id, "session_id": session, "preflight": preflight})
            monitor = _Monitor(config, duck_temp)
            connection = _connect(config, duck_temp)
            monitor.connection = connection
            monitor.start()
            stage_started = time.monotonic()
            try:
                status(current_block=block.block_id, current_stage="source_accounting")
                accounting = source_accounting(connection, block, config)
                accounting_seconds = time.monotonic() - stage_started
                monitor.raise_if_tripped()
                status(current_block=block.block_id, current_stage="aggregation")
                timings = build_block_derivatives(connection, block, config, temporary, monitor)
                monitor.raise_if_tripped()
                status(current_block=block.block_id, current_stage="validation")
                started = time.monotonic()
                atomic_write_json(temporary / "accounting.json", accounting)
                checks = validate_block(connection, block, temporary, accounting)
                timings.update(source_accounting_seconds=accounting_seconds, validation_seconds=time.monotonic() - started)
                monitor.raise_if_tripped()
            except BaseException as error:
                telemetry = monitor.stop()
                connection.close()
                state = "failed"
                (paths.root / "failures").mkdir(exist_ok=True)
                atomic_write_json(paths.root / "failures" / f"{block.block_id}-{session}.json", {"error": repr(error), "traceback": traceback.format_exc(), "telemetry": telemetry, "monitor_reason": monitor.reason})
                _quarantine(paths, temporary, f"block failed: {error!r}")
                status(current_block=block.block_id, error=repr(error))
                _event(paths, {"event": "block_failed", "block_id": block.block_id, "error": repr(error), "telemetry": telemetry})
                raise
            telemetry = monitor.stop()
            connection.close()
            shutil.rmtree(duck_temp, ignore_errors=True)
            files = {name: {"size_bytes": (temporary / name).stat().st_size, "sha256": sha256_file(temporary / name)} for name in BLOCK_FILES}
            rows = {name: pq.read_metadata(temporary / name).num_rows for name in BLOCK_FILES if name.endswith(".parquet")}
            manifest = {"block_id": block.block_id, "run_identity_sha256": identity_sha, "session_id": session, "source_sha256": block.source_sha256,
                        "files": files, "parquet_rows": rows, "checks": checks, "timings": timings, "telemetry": telemetry, "preflight": preflight,
                        "completed_at": _utc_now()}
            atomic_write_json(temporary / "manifest.json", manifest)
            files["manifest.json"] = {"size_bytes": (temporary / "manifest.json").stat().st_size, "sha256": sha256_file(temporary / "manifest.json")}
            config.fault_hook("before_complete", block.block_id)
            atomic_write_json(temporary / "COMPLETE.json", {"block_id": block.block_id, "run_identity_sha256": identity_sha, "files": files, "completed_at": _utc_now()})
            temporary.rename(directory)
            completed.append(block.block_id)
            new.append(block.block_id)
            _event(paths, {"event": "block_completed", "block_id": block.block_id, "session_id": session, "telemetry": telemetry})
            status()
            if telemetry["sampled_peak_rss_bytes"] > config.rss_review_bytes or telemetry["measured_lifetime_peak_rss_bytes"] > config.rss_review_bytes:
                state = "stopped_rss_review"
                status(reason="process RSS exceeded the review threshold; block kept")
                _event(paths, {"event": "stopped", "block_id": block.block_id, "reason": "rss_review", "telemetry": telemetry})
                return {"state": state, "completed_blocks": completed}
        state = "approved_blocks_completed"
        if {b.block_id for b in config.blocks} <= set(completed):
            atomic_write_json(paths.complete, {"run_identity_sha256": identity_sha, "blocks": completed, "completed_at": _utc_now()})
            state = "b2_complete"
        status()
        _event(paths, {"event": "session_finished", "session_id": session, "state": state, "new_blocks": new})
        return {"state": state, "completed_blocks": completed, "new_blocks": new}
    finally:
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        lock.close()


def read_status(run_directory: Path, config: B2Config | None = None, verify: bool = False) -> dict[str, Any]:
    paths = _Paths(Path(run_directory))
    result: dict[str, Any] = {"status": json.loads(paths.status.read_text()) if paths.status.exists() else None,
                              "complete": paths.complete.exists(),
                              "blocks": sorted(p.name for p in paths.blocks.iterdir() if p.is_dir() and not p.name.startswith(TEMPORARY_PREFIX)) if paths.blocks.exists() else [],
                              "temporary": sorted(p.name for p in paths.blocks.glob(f"{TEMPORARY_PREFIX}*")) if paths.blocks.exists() else [],
                              "quarantine": sorted(p.name for p in paths.quarantine.iterdir()) if paths.quarantine.exists() else []}
    if verify and config is not None and paths.identity.exists():
        identity_sha = sha256_file(paths.identity)
        verification = {}
        for block in config.blocks:
            if paths.block(block.block_id).exists():
                try:
                    verify_completed_block(paths, block, identity_sha)
                    verification[block.block_id] = "verified"
                except (B2ValidationError, OSError, KeyError, json.JSONDecodeError) as error:
                    verification[block.block_id] = f"failed: {error}"
        result["verification"] = verification
    return result


# --------------------------------------------------------------------------- window-level accounting


def window_summary(connection: duckdb.DuckDBPyConnection, run_directory: Path, blocks: Sequence[B2Block]) -> dict[str, Any]:
    """Exact accounting for a set of contiguous blocks (a 7-, 14- or 42-day window)."""
    root = Path(run_directory) / "blocks"
    for previous, following in zip(blocks, blocks[1:]):
        if previous.end != following.start:
            raise B2ValidationError("window blocks are not contiguous")
    accounting = [json.loads((root / b.block_id / "accounting.json").read_text()) for b in blocks]
    totals: dict[str, int] = {}
    for a in accounting:
        for key, value in a["totals"].items():
            totals[key] = totals.get(key, 0) + (value or 0)
    combined = "[" + ", ".join(_lit(str(root / b.block_id / "combined_account_minute.parquet")) for b in blocks) + "]"
    distinct = connection.execute(
        f"""SELECT count(DISTINCT user_id), count(DISTINCT user_id) FILTER (WHERE jointly_valid_token_requests > 0),
                   {", ".join(f"count(DISTINCT user_id) FILTER (WHERE {PREFIX[s]}_request_count > 0), count(*) FILTER (WHERE {PREFIX[s]}_request_count > 0)" for s in SCENARIOS)},
                   count(*)
            FROM read_parquet({combined})"""
    ).fetchone()
    grids = "[" + ", ".join(_lit(str(root / b.block_id / "minute_grid.parquet")) for b in blocks) + "]"
    grid = connection.execute(f"SELECT * FROM read_parquet({grids}) ORDER BY minute_start").fetchall()
    names = [d[0] for d in connection.description]
    columns = {name: [row[i] for row in grid] for i, name in enumerate(names)}
    n = sum(b.minutes for b in blocks)
    if len(grid) != n or len(set(columns["minute_start"])) != n:
        raise B2ValidationError("window minute grid incomplete")
    k99 = math.ceil(n * 0.99)
    result: dict[str, Any] = {
        "window": [blocks[0].start.isoformat(sep=" "), blocks[-1].end.isoformat(sep=" ")],
        "blocks": [b.block_id for b in blocks],
        "minutes": n,
        "p99_order_statistic_index_one_based": k99,
        "busiest_one_percent_count": busiest_count(n),
        "totals": totals,
        "distinct_offered_valid_accounts": int(distinct[0]),
        "distinct_recorded_token_accounts": int(distinct[1]),
        "combined_account_minute_rows": int(distinct[-1]),
        "zero_offered_minutes": sum(1 for v in columns["offered_requests"] if v == 0),
        "scenarios": {},
    }
    if result["combined_account_minute_rows"] != sum(int(json.loads((root / b.block_id / "manifest.json").read_text())["parquet_rows"]["combined_account_minute.parquet"]) for b in blocks):
        raise B2ValidationError("window account-minute rows do not equal the sum of block rows")
    minutes = columns["minute_start"]
    offered_top = busiest_minutes(minutes, columns["offered_requests"])
    for i, s in enumerate(SCENARIOS):
        p = PREFIX[s]
        summary = {
            "input_token_cap": SCENARIOS[s],
            "included_requests": totals[f"{p}_included_requests"],
            "excluded_requests": totals["offered_requests"] - totals[f"{p}_included_requests"],
            "exclusion_reasons": {r: totals[f"{p}_excluded_{r}"] for r in EXCLUSION_REASONS},
            "included_it_tokens": totals[f"{p}_included_it_tokens"],
            "included_ot_tokens": totals[f"{p}_included_ot_tokens"],
            "distinct_eligible_accounts": int(distinct[2 + 2 * i]),
            "accounts_without_eligible_workload": int(distinct[0]) - int(distinct[2 + 2 * i]),
            "sparse_account_minute_rows": int(distinct[3 + 2 * i]),
            "zero_workload_minutes": sum(1 for v in columns[f"{p}_requests"] if v == 0),
        }
        if summary["included_requests"] + sum(summary["exclusion_reasons"].values()) != totals["offered_requests"]:
            raise B2ValidationError(f"{p} window accounting does not conserve")
        if (sum(columns[f"{p}_requests"]), sum(columns[f"{p}_it_tokens"]), sum(columns[f"{p}_ot_tokens"])) != (summary["included_requests"], summary["included_it_tokens"], summary["included_ot_tokens"]):
            raise B2ValidationError(f"{p} window minute grid does not reproduce source-window totals")
        for metric, column in (("requests", f"{p}_requests"), ("it_tokens", f"{p}_it_tokens"), ("ot_tokens", f"{p}_ot_tokens")):
            values = columns[column]
            top = busiest_minutes(minutes, values)
            summary[f"{metric}_p99"] = order_statistic(values, 0.99)
            summary[f"{metric}_max"] = max(values)
            summary[f"{metric}_max_minute"] = top[0].isoformat(sep=" ")
            summary[f"{metric}_busiest_one_percent"] = [m.isoformat(sep=" ") for m in top]
        summary["requests_busiest_overlap_with_offered_busiest"] = len(set(offered_top) & set(busiest_minutes(minutes, columns[f"{p}_requests"])))
        result["scenarios"][s] = summary
    for metric in ("offered_requests", "recorded_it_tokens", "recorded_ot_tokens"):
        values = columns[metric]
        result[f"{metric}_p99"] = order_statistic(values, 0.99)
        result[f"{metric}_max"] = max(values)
    return result
