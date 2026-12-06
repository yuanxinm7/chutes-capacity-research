"""Locked acquisition plans and a block-wise, checkpointed request-level extractor.

Stage B0 of the approved round-2 expansion (December 6, 2026).  The module has
two parts.

Plan construction and verification
----------------------------------
:func:`build_acquisition_plan` turns footer metadata (row-group row counts,
``started_at`` and ``rehash_round`` statistics, and compressed column-chunk
sizes) into a plan that fixes the observation window, consecutive acquisition
blocks, the exact row groups that overlap each block, exact projected bytes,
boundary row-group rereads, and the proposed resource and transfer limits.
Exact metadata-derived quantities and estimates are kept in separate keys.
:func:`verify_plan` recomputes every derived quantity from the plan's own
row-group table, so a plan whose blocks, byte counts, or reconciliation totals
have been altered is rejected.  The plan file is additionally identified by
its SHA-256, which the caller must supply.

Extraction runner
-----------------
:func:`run_blockwise_extraction` runs only explicitly approved blocks in one
process (no queues, pipes, or stdout are needed to establish completion).  For
each block it

1. checks run identity, cumulative transfer budget, projected temporary disk,
   free disk, and process RSS;
2. verifies, through the Parquet footer only, that every planned row group of
   every source shard still has the locked row count and compressed size;
3. writes the scoped, unfiltered 12-field relation with a direct DuckDB
   ``COPY`` into a private temporary directory while a monitor thread samples
   RSS, DuckDB scratch bytes, wall time and (optionally) received network bytes,
   interrupting DuckDB if a hard limit is exceeded;
4. validates the artifact from a fresh local connection (schema, scope,
   half-open bounds, duplicates within the block and exactly against earlier
   completed blocks, per-day coverage, token profiles and totals);
5. writes the manifest, HTTP log and profile, then ``COMPLETE.json`` (only after
   validation), and atomically renames the directory to ``blocks/<block_id>``.

On restart, completed blocks are verified (identity, block specification,
file sizes and SHA-256 values, schema and row count) and skipped; leftover
temporary directories are quarantined; a completed block that fails
verification is moved to quarantine and the run stops for review.  Validated
blocks are never overwritten.  No token filtering is applied: missing,
anomalous and over-cap values are preserved exactly.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
import errno
import faulthandler
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import signal
import socket
import sys
import threading
import time
import traceback
from typing import Any, Callable, Iterable, Mapping, Sequence
import uuid

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from src.checkpointed_rotation import (
    TerminationRequested,
    _directory_bytes,
    _fsync_directory,
    _utc_now,
    atomic_write_json,
    measured_peak_rss_bytes,
    sha256_file,
)

PLAN_FORMAT = "chutes-blockwise-extract-plan/1"
RUNNER_FORMAT_VERSION = 1

SOURCE_COLUMNS: tuple[str, ...] = (
    "invocation_id",
    "function_name",
    "chute_id",
    "user_id",
    "rehash_round",
    "instance_id",
    "started_at",
    "completed_at",
    "it",
    "ot",
    "ct",
    "ttft",
)
SOURCE_ARROW_TYPES: dict[str, str] = {
    "invocation_id": "int64",
    "function_name": "string",
    "chute_id": "string",
    "user_id": "string",
    "rehash_round": "int32",
    "instance_id": "string",
    "started_at": "timestamp[us]",
    "completed_at": "timestamp[us]",
    "it": "float",
    "ot": "float",
    "ct": "float",
    "ttft": "float",
}
TOKEN_FIELDS = ("it", "ot", "ct")
TOKEN_THRESHOLDS = (131_072, 163_840)

FIELD_DEFINITIONS = {
    "invocation_id": "int64 request identifier; must be unique within and across blocks (exact check).",
    "user_id": "account identifier; valid when non-null and trim(user_id) <> ''. Invalid IDs are preserved and counted.",
    "started_at": "normalized timestamp[us]; block membership is the half-open interval [start, end).",
    "it": "recorded input tokens (float32). Valid measurement: non-null, finite, >= 0, integer-valued. Not filtered at extraction.",
    "ot": "recorded output tokens (float32). Same validity definition as it. Not filtered at extraction.",
    "ct": "recorded cached tokens (float32). Profiled with the same definition; not an inclusion condition; null in all inspected footers.",
    "token_thresholds": "131072 (primary input cap) and 163840 (required sensitivity) are counted diagnostically only; B2 applies them.",
}

BLOCKS_DIRECTORY = "blocks"
TEMPORARY_PREFIX = ".tmp-"
SOURCE_FILE = "source.parquet"
MANIFEST_FILE = "manifest.json"
HTTP_LOG_FILE = "http_log.json"
PROFILE_FILE = "profile.json"
MARKER_FILE = "COMPLETE.json"
BLOCK_FILES = (SOURCE_FILE, MANIFEST_FILE, HTTP_LOG_FILE, PROFILE_FILE)

FaultHook = Callable[[str, str], None]


class PlanValidationError(ValueError):
    """The plan is malformed or its derived quantities do not reconcile."""


class IncompatibleRunError(RuntimeError):
    """The run directory belongs to a different plan, implementation or configuration."""


class CheckpointValidationError(RuntimeError):
    """A completed block failed verification; it was quarantined and the run stopped."""


class BlockValidationError(RuntimeError):
    """A freshly extracted block violates an integrity requirement."""


class ResourceLimitExceeded(RuntimeError):
    """A preflight or monitored resource limit was exceeded."""


class TransferLimitExceeded(RuntimeError):
    """A transfer budget would be or was exceeded."""


class SourceIdentityError(RuntimeError):
    """A source shard's footer does not match the locked plan."""


class RunLockedError(RuntimeError):
    """Another session holds the run-directory lock."""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _ts(value: str | datetime) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value))


def _iso(value: datetime) -> str:
    return value.isoformat(sep=" ")


def _rg_key(shard: int, index: int) -> str:
    return f"{int(shard)}:{int(index)}"


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def canonical_json_bytes(value: Any) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def implementation_fingerprint() -> str:
    """SHA-256 of this module's source (any code change yields a new identity)."""
    return sha256_file(Path(__file__))


def _overlapping(row_groups: Sequence[Mapping[str, Any]], start: datetime, end: datetime) -> list[Mapping[str, Any]]:
    """Row groups whose [min, max] statistics intersect the half-open [start, end)."""
    return [rg for rg in row_groups if _ts(rg["started_at_max"]) >= start and _ts(rg["started_at_min"]) < end]


# ---------------------------------------------------------------------------
# Plan construction
# ---------------------------------------------------------------------------


def row_group_records_from_footer(shard: int, row_groups: Iterable[Mapping[str, Any]], columns: Sequence[str] = SOURCE_COLUMNS) -> list[dict[str, Any]]:
    """Normalize footer row-group summaries (Gate manifests or map_shard_row_groups) into plan rows."""
    records = []
    for rg in row_groups:
        sizes = rg["compressed_column_sizes"]
        missing = [name for name in columns if name not in sizes]
        if missing:
            raise PlanValidationError(f"shard {shard} row group {rg['index']} lacks sizes for {missing}")
        minimum, maximum = rg["started_at_min"], rg["started_at_max"]
        if minimum is None or maximum is None or rg["rehash_round_min"] is None or rg["rehash_round_max"] is None:
            raise PlanValidationError(f"shard {shard} row group {rg['index']} lacks timestamp or round statistics")
        records.append(
            {
                "key": _rg_key(shard, rg["index"]),
                "shard": int(shard),
                "index": int(rg["index"]),
                "num_rows": int(rg["num_rows"]),
                "started_at_min": _iso(_ts(minimum)),
                "started_at_max": _iso(_ts(maximum)),
                "rehash_round_min": int(rg["rehash_round_min"]),
                "rehash_round_max": int(rg["rehash_round_max"]),
                "compressed_bytes_12_fields": int(sum(int(sizes[name]) for name in columns)),
            }
        )
    return records


def _block_entries(
    row_groups: Sequence[Mapping[str, Any]],
    intervals: Sequence[tuple[str, datetime, datetime]],
) -> list[dict[str, Any]]:
    blocks = []
    previous_keys: set[str] = set()
    for block_id, start, end in intervals:
        members = sorted(_overlapping(row_groups, start, end), key=lambda rg: (rg["shard"], rg["index"]))
        if not members:
            raise PlanValidationError(f"block {block_id} overlaps no row group")
        keys = [rg["key"] for rg in members]
        reread = [key for key in keys if key in previous_keys]
        by_key = {rg["key"]: rg for rg in members}
        blocks.append(
            {
                "block_id": block_id,
                "start_inclusive": _iso(start),
                "end_exclusive": _iso(end),
                "shards": sorted({rg["shard"] for rg in members}),
                "row_group_keys": keys,
                "row_group_count": len(keys),
                "row_group_ranges": _ranges(members),
                "exact_projected_compressed_bytes": sum(rg["compressed_bytes_12_fields"] for rg in members),
                "exact_all_chute_rows_in_row_groups": sum(rg["num_rows"] for rg in members),
                "reread_from_previous_block": {
                    "row_group_keys": reread,
                    "exact_compressed_bytes": sum(by_key[key]["compressed_bytes_12_fields"] for key in reread),
                },
            }
        )
        previous_keys = set(keys)
    return blocks


def _ranges(members: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    by_shard: dict[int, list[int]] = {}
    for rg in members:
        by_shard.setdefault(rg["shard"], []).append(rg["index"])
    result = {}
    for shard, indices in sorted(by_shard.items()):
        indices.sort()
        if indices != list(range(indices[0], indices[-1] + 1)):
            raise PlanValidationError(f"row groups for shard {shard} are not contiguous: {indices}")
        result[str(shard)] = f"{indices[0]}-{indices[-1]}"
    return result


def _block_estimates(block: Mapping[str, Any], estimation: Mapping[str, Any], shard_count: int) -> dict[str, Any]:
    rows = block["exact_all_chute_rows_in_row_groups"]
    exact = block["exact_projected_compressed_bytes"]
    low_share, high_share = estimation["selected_model_share_low"], estimation["selected_model_share_high"]
    selected_low, selected_high = math.floor(rows * low_share), math.ceil(rows * high_share)
    footer_allowance = shard_count * int(estimation["footer_allowance_bytes_per_shard"])
    return {
        "label": "ESTIMATES (not metadata): selected-model share scenarios and W1-derived scaling factors",
        "selected_model_requests_low": selected_low,
        "selected_model_requests_high": selected_high,
        "http_transfer_bytes_low": exact + footer_allowance,
        "http_transfer_bytes_high": math.ceil(exact * estimation["http_to_projection_ratio_high"]) + footer_allowance,
        "local_source_bytes_low": math.floor(selected_low * estimation["source_bytes_per_selected_row"]),
        "local_source_bytes_high": math.ceil(selected_high * estimation["source_bytes_per_selected_row"]),
        "temporary_disk_bytes_high": math.ceil(selected_high * estimation["validation_temp_bytes_per_selected_row"]),
        "peak_rss_bytes_expected_range": list(estimation["peak_rss_bytes_expected_range"]),
    }


def build_acquisition_plan(
    *,
    plan_id: str,
    dataset_repository: str,
    dataset_revision: str,
    chute_id: str,
    model_name: str,
    rehash_round: int,
    window_start: datetime,
    window_end: datetime,
    block_length: timedelta,
    shard_files: Sequence[Mapping[str, Any]],
    row_groups: Sequence[Mapping[str, Any]],
    estimation: Mapping[str, Any],
    limits: Mapping[str, Any],
    context: Mapping[str, Any] | None = None,
    metadata_provenance: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Build a self-verifying acquisition plan from footer metadata only."""
    if window_end <= window_start or block_length <= timedelta(0):
        raise PlanValidationError("invalid window or block length")
    span = window_end - window_start
    if span % block_length:
        raise PlanValidationError("the window must be a whole number of blocks")
    count = span // block_length
    intervals = [(f"b{n + 1}", window_start + n * block_length, window_start + (n + 1) * block_length) for n in range(count)]
    plan = {
        "plan_format": PLAN_FORMAT,
        "plan_id": plan_id,
        "dataset_repository": dataset_repository,
        "dataset_revision": dataset_revision,
        "chute_id": chute_id,
        "model_name": model_name,
        "rehash_round": int(rehash_round),
        "window_start_inclusive": _iso(window_start),
        "window_end_exclusive": _iso(window_end),
        "block_length_seconds": int(block_length.total_seconds()),
        "timestamps_note": "Normalized dataset timestamps, not verified historical calendar dates.",
        "context": dict(context or {}),
        "projected_columns": list(SOURCE_COLUMNS),
        "expected_arrow_types": dict(SOURCE_ARROW_TYPES),
        "field_definitions": dict(FIELD_DEFINITIONS),
        "extraction_predicate": "chute_id = plan.chute_id AND rehash_round = plan.rehash_round AND started_at >= block.start AND started_at < block.end; no token filtering",
        "shard_files": [dict(item) for item in sorted(shard_files, key=lambda item: item["shard"])],
        "metadata_provenance": [dict(item) for item in metadata_provenance],
        "row_groups": sorted((dict(rg) for rg in row_groups), key=lambda rg: (rg["shard"], rg["index"])),
        "estimation_basis": dict(estimation),
        "limits": dict(limits),
    }
    plan["blocks"] = _block_entries(plan["row_groups"], intervals)
    for block in plan["blocks"]:
        block["estimates"] = _block_estimates(block, estimation, len(block["shards"]))
    plan["reconciliation"] = _reconciliation(plan)
    plan["cumulative_estimates"] = _cumulative_estimates(plan)
    verify_plan(plan)
    return plan


def _reconciliation(plan: Mapping[str, Any]) -> dict[str, Any]:
    start, end = _ts(plan["window_start_inclusive"]), _ts(plan["window_end_exclusive"])
    window_members = _overlapping(plan["row_groups"], start, end)
    single = sum(rg["compressed_bytes_12_fields"] for rg in window_members)
    block_total = sum(block["exact_projected_compressed_bytes"] for block in plan["blocks"])
    reread = sum(block["reread_from_previous_block"]["exact_compressed_bytes"] for block in plan["blocks"])
    reread_keys = [key for block in plan["blocks"] for key in block["reread_from_previous_block"]["row_group_keys"]]
    return {
        "label": "EXACT (footer metadata)",
        "unique_overlapping_row_groups": len(window_members),
        "single_pass_projected_compressed_bytes": single,
        "block_total_projected_compressed_bytes": block_total,
        "boundary_reread_bytes": block_total - single,
        "boundary_reread_bytes_by_block_sum": reread,
        "boundary_reread_row_group_keys": reread_keys,
        "all_chute_rows_in_overlapping_row_groups": sum(rg["num_rows"] for rg in window_members),
    }


def _cumulative_estimates(plan: Mapping[str, Any]) -> dict[str, Any]:
    keys = (
        "selected_model_requests_low",
        "selected_model_requests_high",
        "http_transfer_bytes_low",
        "http_transfer_bytes_high",
        "local_source_bytes_low",
        "local_source_bytes_high",
    )
    totals = {key: sum(block["estimates"][key] for block in plan["blocks"]) for key in keys}
    totals["temporary_disk_bytes_high_max_single_block"] = max(block["estimates"]["temporary_disk_bytes_high"] for block in plan["blocks"])
    totals["label"] = "ESTIMATES (not metadata)"
    return totals


def verify_plan(plan: Mapping[str, Any], *, expected_reconciliation: Mapping[str, int] | None = None) -> None:
    """Recompute every derived quantity from the row-group table; raise on any mismatch."""
    if plan.get("plan_format") != PLAN_FORMAT:
        raise PlanValidationError("unknown plan format")
    if list(plan["projected_columns"]) != list(SOURCE_COLUMNS) or dict(plan["expected_arrow_types"]) != SOURCE_ARROW_TYPES:
        raise PlanValidationError("plan does not use the approved 12-field schema")
    start, end = _ts(plan["window_start_inclusive"]), _ts(plan["window_end_exclusive"])
    rgs = plan["row_groups"]
    keys = [rg["key"] for rg in rgs]
    if len(set(keys)) != len(keys) or any(rg["key"] != _rg_key(rg["shard"], rg["index"]) for rg in rgs):
        raise PlanValidationError("row-group keys are duplicated or malformed")
    ordered = sorted(rgs, key=lambda rg: (rg["shard"], rg["index"]))
    for current, following in zip(ordered, ordered[1:]):
        if _ts(following["started_at_min"]) < _ts(current["started_at_max"]):
            raise PlanValidationError(f"row groups {current['key']} and {following['key']} overlap in time")
    members = _overlapping(rgs, start, end)
    if not members:
        raise PlanValidationError("no row group overlaps the window")
    # Footer metadata must reach both window edges (the table may include the
    # adjacent non-overlapping row groups for this purpose).
    if min(_ts(rg["started_at_min"]) for rg in rgs) > start:
        raise PlanValidationError("footer metadata does not cover the window start")
    if max(_ts(rg["started_at_max"]) for rg in rgs) < end:
        raise PlanValidationError("footer metadata does not demonstrate coverage through the window end")
    for rg in members:
        if not (rg["rehash_round_min"] == rg["rehash_round_max"] == plan["rehash_round"]):
            raise PlanValidationError(f"row group {rg['key']} is not wholly in rehash round {plan['rehash_round']} by its statistics")
    length = timedelta(seconds=plan["block_length_seconds"])
    blocks = plan["blocks"]
    expected_intervals = []
    cursor = start
    n = 0
    while cursor < end:
        n += 1
        expected_intervals.append((f"b{n}", cursor, cursor + length))
        cursor += length
    if cursor != end:
        raise PlanValidationError("blocks do not tile the window")
    recomputed = _block_entries(rgs, expected_intervals)
    for block, again in zip(blocks, recomputed):
        for key, value in again.items():
            if block.get(key) != value:
                raise PlanValidationError(f"block {block.get('block_id')} field {key} does not match the row-group table")
        if block["estimates"] != _block_estimates(block, plan["estimation_basis"], len(block["shards"])):
            raise PlanValidationError(f"block {block['block_id']} estimates do not match the estimation basis")
    if len(blocks) != len(recomputed):
        raise PlanValidationError("unexpected number of blocks")
    if plan["reconciliation"] != _reconciliation(plan):
        raise PlanValidationError("plan reconciliation totals do not match")
    if plan["cumulative_estimates"] != _cumulative_estimates(plan):
        raise PlanValidationError("cumulative estimates do not match")
    if expected_reconciliation:
        for key, value in expected_reconciliation.items():
            if plan["reconciliation"].get(key) != value:
                raise PlanValidationError(f"reconciliation {key}={plan['reconciliation'].get(key)} differs from expected {value}")
    required_limits = {
        "per_block_http_review_ratio",
        "per_block_http_hard_ratio",
        "inflight_received_bytes_hard_ratio",
        "inflight_received_bytes_hard_allowance",
        "cumulative_http_hard_bytes",
        "rss_review_bytes",
        "rss_hard_bytes",
        "duckdb_temp_hard_bytes",
        "projected_temp_subdivision_trigger_bytes",
        "free_disk_margin_bytes",
        "per_block_timeout_seconds",
    }
    missing = required_limits - set(plan["limits"])
    if missing:
        raise PlanValidationError(f"plan limits are missing {sorted(missing)}")


def load_locked_plan(path: Path, expected_sha256: str, *, expected_reconciliation: Mapping[str, int] | None = None) -> tuple[dict[str, Any], str]:
    """Load a plan, verify its file SHA-256 against the locked value, and re-verify its content."""
    data = Path(path).read_bytes()
    digest = _sha256_bytes(data)
    if digest != expected_sha256:
        raise IncompatibleRunError(f"plan SHA-256 {digest} does not match the locked value {expected_sha256}")
    plan = json.loads(data)
    verify_plan(plan, expected_reconciliation=expected_reconciliation)
    return plan, digest


# ---------------------------------------------------------------------------
# Subdivision
# ---------------------------------------------------------------------------


def subdivide_block_spec(plan: Mapping[str, Any], block_id: str, boundaries: Sequence[datetime]) -> list[dict[str, Any]]:
    """Split a plan block at interior, minute-aligned boundaries into contiguous sub-blocks.

    Coverage is exact and nonoverlapping: sub-block i is [b_i, b_{i+1}).  Each
    sub-block's row groups are recomputed from the plan's row-group table, and
    the additional bytes from row groups read by more than one sub-block are
    reported.
    """
    parent = next((block for block in plan["blocks"] if block["block_id"] == block_id), None)
    if parent is None:
        raise PlanValidationError(f"unknown block {block_id}")
    start, end = _ts(parent["start_inclusive"]), _ts(parent["end_exclusive"])
    cuts = [_ts(value) for value in boundaries]
    if not cuts or cuts != sorted(set(cuts)) or any(not start < cut < end for cut in cuts):
        raise PlanValidationError("boundaries must be distinct, ascending and strictly inside the block")
    if any(cut.second or cut.microsecond for cut in cuts):
        raise PlanValidationError("boundaries must be whole minutes")
    edges = [start, *cuts, end]
    intervals = [(f"{block_id}.{n + 1}", edges[n], edges[n + 1]) for n in range(len(edges) - 1)]
    entries = _block_entries(plan["row_groups"], intervals)
    total = sum(entry["exact_projected_compressed_bytes"] for entry in entries)
    for entry in entries:
        entry["parent_block_id"] = block_id
        entry["estimates"] = _block_estimates(entry, plan["estimation_basis"], len(entry["shards"]))
        entry["subdivision_additional_reread_bytes_total"] = total - parent["exact_projected_compressed_bytes"]
    return entries


def effective_blocks(plan: Mapping[str, Any], subdivisions: Mapping[str, Sequence[str]]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for block in plan["blocks"]:
        if block["block_id"] in subdivisions:
            result.extend(subdivide_block_spec(plan, block["block_id"], [_ts(item) for item in subdivisions[block["block_id"]]]))
        else:
            result.append(dict(block))
    return result


def block_spec_sha256(block: Mapping[str, Any], plan_sha256: str) -> str:
    core = {
        "plan_sha256": plan_sha256,
        "block_id": block["block_id"],
        "start_inclusive": block["start_inclusive"],
        "end_exclusive": block["end_exclusive"],
        "row_group_keys": list(block["row_group_keys"]),
        "shards": list(block["shards"]),
        "exact_projected_compressed_bytes": block["exact_projected_compressed_bytes"],
    }
    return _sha256_bytes(canonical_json_bytes(core))


# ---------------------------------------------------------------------------
# DuckDB, source identity and validation
# ---------------------------------------------------------------------------


def configure_connection(connection: duckdb.DuckDBPyConnection, temp_directory: Path, *, memory_limit: str, threads: int, max_temp: str) -> None:
    temp_directory.mkdir(parents=True, exist_ok=True)
    connection.execute(f"SET threads = {int(threads)}")
    connection.execute("SET memory_limit = ?", [memory_limit])
    connection.execute("SET max_temp_directory_size = ?", [max_temp])
    connection.execute("SET temp_directory = ?", [str(temp_directory)])
    connection.execute("SET enable_progress_bar = false")
    connection.execute("SET preserve_insertion_order = true")


def verify_source_identity(connection: duckdb.DuckDBPyConnection, plan: Mapping[str, Any], block: Mapping[str, Any], source_locations: Mapping[int, str]) -> dict[str, Any]:
    """Compare the footer of every shard in the block with the locked plan (footer reads only)."""
    shard_info = {item["shard"]: item for item in plan["shard_files"]}
    row_groups = {rg["key"]: rg for rg in plan["row_groups"]}
    checked = []
    for shard in block["shards"]:
        location = source_locations[shard]
        rows = connection.execute(
            f"""
            SELECT row_group_id, max(row_group_num_rows), sum(total_compressed_size), count(*)
            FROM parquet_metadata({_sql_literal(location)})
            GROUP BY row_group_id ORDER BY row_group_id
            """
        ).fetchall()
        expected_groups = shard_info[shard]["num_row_groups"]
        if len(rows) != expected_groups:
            raise SourceIdentityError(f"shard {shard} has {len(rows)} row groups; plan expects {expected_groups}")
        by_index = {int(index): (int(num_rows), int(size), int(columns)) for index, num_rows, size, columns in rows}
        for key in block["row_group_keys"]:
            planned = row_groups[key]
            if planned["shard"] != shard:
                continue
            observed = by_index.get(planned["index"])
            if observed is None or observed[0] != planned["num_rows"] or observed[1] != planned["compressed_bytes_12_fields"] or observed[2] != len(SOURCE_COLUMNS):
                raise SourceIdentityError(f"row group {key} footer differs from the plan: observed {observed}")
        checked.append({"shard": shard, "row_groups_in_file": len(rows), "planned_row_groups_verified": sum(1 for key in block["row_group_keys"] if row_groups[key]["shard"] == shard)})
    return {"shards": checked}


def scoped_source_query(paths_sql: str, plan: Mapping[str, Any], block: Mapping[str, Any]) -> tuple[str, list[Any]]:
    """The exact, unfiltered scope predicate used for extraction (no token filtering)."""
    query = (
        f"SELECT {', '.join(SOURCE_COLUMNS)} FROM read_parquet({paths_sql}) "
        "WHERE chute_id = ? AND rehash_round = ? AND started_at >= ? AND started_at < ?"
    )
    return query, [plan["chute_id"], plan["rehash_round"], _ts(block["start_inclusive"]), _ts(block["end_exclusive"])]


def _token_profile_sql(field_name: str) -> str:
    finite = f"({field_name} IS NOT NULL AND NOT isnan({field_name}) AND NOT isinf({field_name}))"
    valid = f"({finite} AND {field_name} >= 0 AND {field_name} = floor({field_name}))"
    parts = [
        f"count(*) FILTER (WHERE {field_name} IS NULL) AS {field_name}_null",
        f"count(*) FILTER (WHERE {field_name} IS NOT NULL AND (isnan({field_name}) OR isinf({field_name}))) AS {field_name}_non_finite",
        f"count(*) FILTER (WHERE {finite} AND {field_name} < 0) AS {field_name}_negative",
        f"count(*) FILTER (WHERE {finite} AND {field_name} >= 0 AND {field_name} <> floor({field_name})) AS {field_name}_non_integer",
        f"count(*) FILTER (WHERE {valid}) AS {field_name}_valid",
        f"count(*) FILTER (WHERE {valid} AND {field_name} = 0) AS {field_name}_valid_zero",
        f"sum(CASE WHEN {valid} THEN CAST({field_name} AS HUGEINT) END) AS {field_name}_valid_sum",
    ]
    parts += [f"count(*) FILTER (WHERE {valid} AND {field_name} > {threshold}) AS {field_name}_valid_above_{threshold}" for threshold in TOKEN_THRESHOLDS]
    return ",\n".join(parts)


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return _iso(value)
    if isinstance(value, float) and not math.isfinite(value):
        return repr(value)
    return value


def validate_block_artifact(
    connection: duckdb.DuckDBPyConnection,
    artifact: Path,
    plan: Mapping[str, Any],
    block: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate one block artifact exactly; raise BlockValidationError on any integrity failure."""
    metadata = pq.read_metadata(artifact)
    schema = metadata.schema.to_arrow_schema()
    observed_types = {name: str(schema.field(name).type) for name in schema.names}
    if list(schema.names) != list(SOURCE_COLUMNS) or observed_types != SOURCE_ARROW_TYPES:
        raise BlockValidationError(f"schema mismatch: {observed_types}")
    start, end = _ts(block["start_inclusive"]), _ts(block["end_exclusive"])
    source = f"read_parquet({_sql_literal(str(artifact))})"
    labels_and_sql = [
        ("request_count", "count(*)"),
        ("distinct_invocation_ids", "count(DISTINCT invocation_id)"),
        ("null_invocation_ids", "count(*) FILTER (WHERE invocation_id IS NULL)"),
        ("invocation_id_min", "min(invocation_id)"),
        ("invocation_id_max", "max(invocation_id)"),
        ("wrong_chute_rows", "count(*) FILTER (WHERE chute_id IS DISTINCT FROM ?)"),
        ("wrong_round_rows", "count(*) FILTER (WHERE rehash_round IS DISTINCT FROM ?)"),
        ("outside_block_rows", "count(*) FILTER (WHERE started_at IS NULL OR started_at < ? OR started_at >= ?)"),
        ("invalid_account_rows", "count(*) FILTER (WHERE user_id IS NULL OR trim(user_id) = '')"),
        ("distinct_valid_accounts", "count(DISTINCT user_id) FILTER (WHERE user_id IS NOT NULL AND trim(user_id) <> '')"),
        ("minimum_started_at", "min(started_at)"),
        ("maximum_started_at", "max(started_at)"),
    ]
    query = "SELECT " + ",\n".join(f"{sql} AS {label}" for label, sql in labels_and_sql) + ",\n" + ",\n".join(_token_profile_sql(name) for name in TOKEN_FIELDS)
    query += ",\n count(*) FILTER (WHERE it IS NULL AND ot IS NULL) AS it_and_ot_both_null"
    query += f"\nFROM {source}"
    cursor = connection.execute(query, [plan["chute_id"], plan["rehash_round"], start, end])
    names = [description[0] for description in cursor.description]
    summary = {name: _json_value(value) for name, value in zip(names, cursor.fetchone())}
    for key in list(summary):
        if key.endswith("_valid_sum") and summary[key] is not None:
            summary[key] = int(summary[key])
    if summary["request_count"] != metadata.num_rows:
        raise BlockValidationError("row count differs between Parquet metadata and query")
    if summary["null_invocation_ids"]:
        raise BlockValidationError(f"{summary['null_invocation_ids']} null invocation IDs")
    if summary["distinct_invocation_ids"] != summary["request_count"]:
        raise BlockValidationError(f"{summary['request_count'] - summary['distinct_invocation_ids']} duplicate invocation IDs within the block")
    if summary["wrong_chute_rows"] or summary["wrong_round_rows"] or summary["outside_block_rows"]:
        raise BlockValidationError("rows outside the locked chute, round or half-open block interval")
    for name in TOKEN_FIELDS:
        accounted = sum(summary[f"{name}_{part}"] for part in ("null", "non_finite", "negative", "non_integer", "valid"))
        if accounted != summary["request_count"]:
            raise BlockValidationError(f"{name} profile does not partition the rows")
    daily = connection.execute(
        f"""
        SELECT date_trunc('day', started_at) AS day,
               count(*) AS requests,
               count(*) FILTER (WHERE user_id IS NOT NULL AND trim(user_id) <> '') AS valid_account_requests,
               count(DISTINCT user_id) FILTER (WHERE user_id IS NOT NULL AND trim(user_id) <> '') AS distinct_valid_accounts,
               sum(CASE WHEN it IS NOT NULL AND NOT isnan(it) AND NOT isinf(it) AND it >= 0 AND it = floor(it) THEN CAST(it AS HUGEINT) END) AS it_valid_sum,
               sum(CASE WHEN ot IS NOT NULL AND NOT isnan(ot) AND NOT isinf(ot) AND ot >= 0 AND ot = floor(ot) THEN CAST(ot AS HUGEINT) END) AS ot_valid_sum
        FROM {source}
        GROUP BY 1 ORDER BY 1
        """
    ).fetchall()
    observed = {(row[0] if isinstance(row[0], datetime) else datetime(row[0].year, row[0].month, row[0].day)): row for row in daily}
    days = []
    day = datetime(start.year, start.month, start.day)
    while day < end:
        covered_start, covered_end = max(day, start), min(day + timedelta(days=1), end)
        row = observed.pop(day, None)
        days.append(
            {
                "day": _iso(day),
                "covered_start": _iso(covered_start),
                "covered_end_exclusive": _iso(covered_end),
                "requests": int(row[1]) if row else 0,
                "valid_account_requests": int(row[2]) if row else 0,
                "distinct_valid_accounts": int(row[3]) if row else 0,
                "it_valid_sum": int(row[4]) if row and row[4] is not None else 0,
                "ot_valid_sum": int(row[5]) if row and row[5] is not None else 0,
            }
        )
        day += timedelta(days=1)
    if observed:
        raise BlockValidationError("rows on days outside the block")
    if sum(item["requests"] for item in days) != summary["request_count"]:
        raise BlockValidationError("per-day request counts do not sum to the block total")
    for name in ("it", "ot"):
        if sum(item[f"{name}_valid_sum"] for item in days) != (summary[f"{name}_valid_sum"] or 0):
            raise BlockValidationError(f"per-day {name} sums do not equal the block total")
    return {
        "schema": {name: observed_types[name] for name in SOURCE_COLUMNS},
        "parquet_row_groups": metadata.num_row_groups,
        "summary": summary,
        "days": days,
        "zero_request_full_days": [item["day"] for item in days if item["requests"] == 0 and item["covered_start"] == item["day"] and _ts(item["covered_end_exclusive"]) == _ts(item["day"]) + timedelta(days=1)],
    }


def cross_block_duplicates(connection: duckdb.DuckDBPyConnection, artifact: Path, id_range: tuple[int, int], completed: Sequence[tuple[str, Path, tuple[int, int]]]) -> dict[str, Any]:
    """Exact cross-block duplicate check, restricted to completed blocks whose ID ranges overlap."""
    checks = []
    total = 0
    low, high = id_range
    for block_id, path, (other_low, other_high) in completed:
        if other_high < low or other_low > high:
            checks.append({"block_id": block_id, "id_ranges_overlap": False, "duplicates": 0})
            continue
        count = connection.execute(
            f"""
            SELECT count(*) FROM read_parquet({_sql_literal(str(artifact))}) AS new
            WHERE new.invocation_id IN (
                SELECT invocation_id FROM read_parquet({_sql_literal(str(path))})
                WHERE invocation_id BETWEEN ? AND ?
            )
            """,
            [low, high],
        ).fetchone()[0]
        checks.append({"block_id": block_id, "id_ranges_overlap": True, "duplicates": int(count)})
        total += int(count)
    return {"checked_against": checks, "duplicates_total": total}


def summarize_http_log(entries: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    by_status: dict[str, int] = {}
    response_bytes = 0
    full_get = 0
    for entry in entries:
        status = str(entry.get("status"))
        by_status[status] = by_status.get(status, 0) + 1
        length = entry.get("content_length")
        if length is not None and str(entry.get("method", "GET")).upper() == "GET":
            response_bytes += int(length)
        if str(entry.get("method", "")).upper() == "GET" and not entry.get("range") and "200" in status:
            full_get += 1
    return {
        "requests": len(entries),
        "by_status": by_status,
        "response_content_length_bytes": response_bytes,
        "non_range_get_200_responses": full_get,
        "measurement_note": "Sum of GET response Content-Length headers logged by DuckDB; not a socket measurement.",
    }


def duckdb_http_log(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    try:
        rows = connection.execute(
            "SELECT timestamp, request.type, request.url, request.headers, response.status, response.headers FROM duckdb_logs_parsed('HTTP')"
        ).fetchall()
    except duckdb.Error:
        return []
    entries = []
    for timestamp, method, url, request_headers, status, response_headers in rows:
        request_headers = dict(request_headers or {})
        response_headers = {str(k).lower(): v for k, v in dict(response_headers or {}).items()}
        entries.append(
            {
                "timestamp": str(timestamp),
                "method": method,
                "url": url,
                "range": request_headers.get("Range") or request_headers.get("range"),
                "status": status,
                "content_length": int(response_headers["content-length"]) if response_headers.get("content-length", "").isdigit() else None,
                "content_range": response_headers.get("content-range"),
            }
        )
    return entries


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------


def _system_received_bytes() -> int:
    return int(psutil.net_io_counters().bytes_recv)


@dataclass(frozen=True)
class ExtractionConfig:
    plan_path: Path
    expected_plan_sha256: str
    source_locations: Mapping[int, str]
    remote: bool
    expected_reconciliation: Mapping[str, int] | None = None
    duckdb_memory_limit: str = "2GB"
    duckdb_threads: int = 1
    duckdb_max_temp_directory_size: str = "30GB"
    sample_interval_seconds: float = 1.0
    heartbeat_interval_seconds: float = 10.0
    hard_exit_grace_seconds: float = 600.0
    install_signal_handlers: bool = True
    crash_diagnostics: bool = True
    # Injectable measurements (tests replace these; production uses the defaults).
    rss_reader: Callable[[], int] = field(default=lambda: psutil.Process().memory_info().rss, compare=False)
    free_disk_reader: Callable[[Path], int] = field(default=lambda path: shutil.disk_usage(path).free, compare=False)
    received_bytes_reader: Callable[[], int] | None = field(default=_system_received_bytes, compare=False)
    http_log_reader: Callable[[duckdb.DuckDBPyConnection], list[dict[str, Any]]] = field(default=duckdb_http_log, compare=False)


class _Paths:
    def __init__(self, root: Path):
        self.root = root

    identity = property(lambda self: self.root / "run_identity.json")
    status = property(lambda self: self.root / "run_status.json")
    events = property(lambda self: self.root / "events.jsonl")
    lock = property(lambda self: self.root / "run.lock")
    subdivisions = property(lambda self: self.root / "subdivisions.json")
    blocks = property(lambda self: self.root / BLOCKS_DIRECTORY)
    quarantine = property(lambda self: self.root / "quarantine")
    failures = property(lambda self: self.root / "failures")
    crash_log = property(lambda self: self.root / "crash_traceback.log")
    dataset_complete = property(lambda self: self.root / "DATASET_COMPLETE.json")

    def block(self, block_id: str) -> Path:
        return self.blocks / block_id


def _event(paths: _Paths, event: dict[str, Any]) -> None:
    line = json.dumps({"at": _utc_now(), **event}, sort_keys=True, default=str) + "\n"
    with paths.events.open("a", encoding="utf-8") as handle:
        handle.write(line)
        handle.flush()
        os.fsync(handle.fileno())


def _acquire_lock(paths: _Paths) -> Any:
    handle = paths.lock.open("a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        handle.close()
        if error.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
            raise RunLockedError(f"another session holds {paths.lock}") from error
        raise
    handle.seek(0)
    handle.truncate()
    handle.write(json.dumps({"pid": os.getpid(), "host": socket.gethostname(), "at": _utc_now()}) + "\n")
    handle.flush()
    return handle


def read_subdivisions(run_directory: Path) -> dict[str, list[str]]:
    path = _Paths(Path(run_directory)).subdivisions
    if not path.exists():
        return {}
    return {key: list(value["boundaries"]) for key, value in json.loads(path.read_text())["subdivisions"].items()}


def record_subdivision(run_directory: Path, plan: Mapping[str, Any], plan_sha256: str, block_id: str, boundaries: Sequence[datetime], reason: str) -> list[dict[str, Any]]:
    """Append a transparent subdivision amendment; refused if any affected block already completed."""
    paths = _Paths(Path(run_directory))
    paths.root.mkdir(parents=True, exist_ok=True)
    existing = json.loads(paths.subdivisions.read_text()) if paths.subdivisions.exists() else {"plan_sha256": plan_sha256, "subdivisions": {}, "history": []}
    if existing["plan_sha256"] != plan_sha256:
        raise IncompatibleRunError("subdivision file belongs to a different plan")
    if paths.blocks.exists() and any(
        entry.is_dir() and not entry.name.startswith(TEMPORARY_PREFIX) and (entry.name == block_id or entry.name.startswith(block_id + "."))
        for entry in paths.blocks.iterdir()
    ):
        raise PlanValidationError(f"block {block_id} (or a sub-block) is already complete; subdivision would alter a validated block")
    entries = subdivide_block_spec(plan, block_id, boundaries)
    existing["subdivisions"][block_id] = {"boundaries": [_iso(_ts(item)) for item in boundaries]}
    existing["history"].append(
        {
            "at": _utc_now(),
            "block_id": block_id,
            "boundaries": [_iso(_ts(item)) for item in boundaries],
            "reason": reason,
            "sub_blocks": [{key: entry[key] for key in ("block_id", "start_inclusive", "end_exclusive", "row_group_ranges", "exact_projected_compressed_bytes")} for entry in entries],
            "additional_reread_bytes": entries[0]["subdivision_additional_reread_bytes_total"],
        }
    )
    atomic_write_json(paths.subdivisions, existing)
    if paths.events.parent.exists():
        _event(paths, {"event": "block_subdivided", "block_id": block_id, "boundaries": existing["subdivisions"][block_id]["boundaries"], "reason": reason})
    return entries


class _Monitor:
    """Samples RSS, DuckDB scratch bytes, received bytes and wall time; interrupts on a hard limit."""

    def __init__(self, config: ExtractionConfig, limits: Mapping[str, Any], temp_directory: Path, inflight_limit: int | None, timeout: float, heartbeat: Callable[[], None]):
        self.config, self.limits, self.temp_directory = config, limits, temp_directory
        self.inflight_limit, self.timeout, self.heartbeat = inflight_limit, timeout, heartbeat
        self.connection: duckdb.DuckDBPyConnection | None = None
        self.reason: str | None = None
        self.peak_rss = 0
        self.peak_temp = 0
        self.received_start = config.received_bytes_reader() if config.received_bytes_reader else None
        self.peak_received = 0
        self.started = time.monotonic()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="extract-monitor", daemon=True)

    def check(self) -> None:
        rss = int(self.config.rss_reader())
        temp = _directory_bytes(self.temp_directory)
        self.peak_rss, self.peak_temp = max(self.peak_rss, rss), max(self.peak_temp, temp)
        if self.received_start is not None and self.config.received_bytes_reader is not None:
            self.peak_received = max(self.peak_received, int(self.config.received_bytes_reader()) - self.received_start)
        reason = None
        if rss > self.limits["rss_hard_bytes"]:
            reason = f"process RSS {rss} exceeded hard limit {self.limits['rss_hard_bytes']}"
        elif temp > self.limits["duckdb_temp_hard_bytes"]:
            reason = f"DuckDB temporary bytes {temp} exceeded {self.limits['duckdb_temp_hard_bytes']}"
        elif self.inflight_limit is not None and self.peak_received > self.inflight_limit:
            reason = f"system-wide received bytes {self.peak_received} exceeded in-flight limit {self.inflight_limit}"
        elif time.monotonic() - self.started > self.timeout:
            reason = f"block exceeded timeout {self.timeout} s"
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
            kind = TransferLimitExceeded if "received bytes" in self.reason else ResourceLimitExceeded
            raise kind(self.reason)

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
            "system_wide_received_bytes_delta": self.peak_received if self.received_start is not None else None,
            "elapsed_seconds": time.monotonic() - self.started,
            "notes": "RSS and temp are periodic samples (spikes between samples can be missed); ru_maxrss is the kernel lifetime peak of this process; received bytes are system-wide (an upper bound on this process).",
        }

    def _run(self) -> None:
        last = 0.0
        while not self._stop.wait(self.config.sample_interval_seconds):
            self.check()
            if time.monotonic() - last >= self.config.heartbeat_interval_seconds:
                last = time.monotonic()
                try:
                    self.heartbeat()
                except OSError:
                    pass


class _Session:
    def __init__(self, config: ExtractionConfig, paths: _Paths, plan: dict[str, Any], plan_sha: str, fault_hook: FaultHook | None):
        self.config, self.paths, self.plan, self.plan_sha = config, paths, plan, plan_sha
        self.fault_hook = fault_hook or (lambda stage, block_id: None)
        self.session_id = uuid.uuid4().hex
        self.status: dict[str, Any] = {}
        self.completed: dict[str, dict[str, Any]] = {}
        self.blocks: list[dict[str, Any]] = []
        self.identity: dict[str, Any] = {}
        self.identity_sha = ""

    def write_status(self, **updates: Any) -> None:
        self.status.update(updates)
        self.status["updated_at"] = _utc_now()
        atomic_write_json(self.paths.status, self.status)

    def heartbeat(self) -> None:
        self.write_status(heartbeat_at=_utc_now())

    def establish_identity(self) -> None:
        identity = {
            "runner_format_version": RUNNER_FORMAT_VERSION,
            "implementation_fingerprint": implementation_fingerprint(),
            "plan_sha256": self.plan_sha,
            "plan_id": self.plan["plan_id"],
            "dataset_repository": self.plan["dataset_repository"],
            "dataset_revision": self.plan["dataset_revision"],
            "chute_id": self.plan["chute_id"],
            "rehash_round": self.plan["rehash_round"],
            "window": [self.plan["window_start_inclusive"], self.plan["window_end_exclusive"]],
            "projected_columns": list(SOURCE_COLUMNS),
            "expected_arrow_types": dict(SOURCE_ARROW_TYPES),
            "remote": self.config.remote,
            "source_locations": {str(key): value for key, value in sorted(self.config.source_locations.items())},
            "duckdb": {
                "version": duckdb.__version__,
                "threads": self.config.duckdb_threads,
                "memory_limit": self.config.duckdb_memory_limit,
                "max_temp_directory_size": self.config.duckdb_max_temp_directory_size,
            },
            "pyarrow_version": pa.__version__,
        }
        if self.paths.identity.exists():
            existing = json.loads(self.paths.identity.read_text())
            differences = sorted(key for key in set(existing) | set(identity) if existing.get(key) != identity.get(key))
            if differences:
                raise IncompatibleRunError(f"run identity differs in {differences}")
        else:
            atomic_write_json(self.paths.identity, identity)
            _event(self.paths, {"event": "identity_created", "plan_sha256": self.plan_sha})
        self.identity = identity
        self.identity_sha = sha256_file(self.paths.identity)

    def quarantine(self, path: Path, reason: str) -> Path:
        self.paths.quarantine.mkdir(exist_ok=True)
        destination = self.paths.quarantine / f"{path.name.lstrip('.')}-{datetime.now().strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"
        os.replace(path, destination)
        (destination / "QUARANTINE_REASON.txt").write_text(reason + "\n")
        _fsync_directory(self.paths.quarantine)
        _event(self.paths, {"event": "quarantined", "source": path.name, "destination": destination.name, "reason": reason})
        return destination

    def verify_completed_block(self, block: Mapping[str, Any]) -> dict[str, Any]:
        directory = self.paths.block(block["block_id"])
        marker_path = directory / MARKER_FILE
        if not marker_path.is_file():
            raise CheckpointValidationError(f"{directory.name} has no completion marker")
        marker = json.loads(marker_path.read_text())
        if marker.get("run_identity_sha256") != self.identity_sha or marker.get("plan_sha256") != self.plan_sha:
            raise CheckpointValidationError(f"{directory.name} belongs to a different run identity or plan")
        if marker.get("block_spec_sha256") != block_spec_sha256(block, self.plan_sha):
            raise CheckpointValidationError(f"{directory.name} block specification differs from the current plan")
        for name in BLOCK_FILES:
            path = directory / name
            expected = marker["files"].get(name)
            if not path.is_file() or expected is None or path.stat().st_size != expected["size_bytes"] or sha256_file(path) != expected["sha256"]:
                raise CheckpointValidationError(f"{directory.name}/{name} is missing or does not match its recorded size/SHA-256")
        manifest = json.loads((directory / MANIFEST_FILE).read_text())
        metadata = pq.read_metadata(directory / SOURCE_FILE)
        schema = metadata.schema.to_arrow_schema()
        if list(schema.names) != list(SOURCE_COLUMNS) or {name: str(schema.field(name).type) for name in schema.names} != SOURCE_ARROW_TYPES:
            raise CheckpointValidationError(f"{directory.name} source schema differs")
        if metadata.num_rows != manifest["validation"]["summary"]["request_count"]:
            raise CheckpointValidationError(f"{directory.name} row count differs from its manifest")
        return manifest

    def scan(self) -> None:
        self.paths.blocks.mkdir(exist_ok=True)
        for entry in sorted(self.paths.blocks.iterdir()):
            if entry.name.startswith(TEMPORARY_PREFIX):
                self.quarantine(entry, "incomplete temporary block directory from an earlier session")
        known = {block["block_id"]: block for block in self.blocks}
        for entry in sorted(self.paths.blocks.iterdir()):
            if not entry.is_dir():
                continue
            block = known.get(entry.name)
            if block is None:
                raise IncompatibleRunError(f"completed block {entry.name} is not in the current effective block list (subdivision conflict)")
            try:
                self.completed[entry.name] = self.verify_completed_block(block)
            except CheckpointValidationError as error:
                self.quarantine(entry, f"completed block failed verification: {error}")
                raise CheckpointValidationError(f"{error}; the block was quarantined and must be reviewed before re-extraction") from error

    def coverage(self) -> dict[str, Any]:
        """Combine per-day counts across completed blocks; report fully covered zero-request days."""
        coverage: dict[str, dict[str, Any]] = {}
        for manifest in self.completed.values():
            for item in manifest["validation"]["days"]:
                entry = coverage.setdefault(item["day"], {"requests": 0, "intervals": []})
                entry["requests"] += item["requests"]
                entry["intervals"].append((item["covered_start"], item["covered_end_exclusive"]))
        fully_covered_zero = []
        covered_days = 0
        for day, entry in sorted(coverage.items()):
            intervals = sorted((_ts(a), _ts(b)) for a, b in entry["intervals"])
            cursor = _ts(day)
            for a, b in intervals:
                if a > cursor:
                    break
                cursor = max(cursor, b)
            if cursor >= _ts(day) + timedelta(days=1):
                covered_days += 1
                if entry["requests"] == 0:
                    fully_covered_zero.append(day)
        return {"fully_covered_days": covered_days, "zero_request_full_days": fully_covered_zero}

    def measured_transfer_so_far(self) -> int:
        return sum(manifest["transfer"]["http"]["response_content_length_bytes"] for manifest in self.completed.values())

    def preflight(self, block: Mapping[str, Any]) -> dict[str, Any]:
        limits = self.plan["limits"]
        estimates = block["estimates"]
        hard_block = math.ceil(block["exact_projected_compressed_bytes"] * limits["per_block_http_hard_ratio"]) + estimates["http_transfer_bytes_low"] - block["exact_projected_compressed_bytes"]
        projected_cumulative = self.measured_transfer_so_far() + hard_block
        if projected_cumulative > limits["cumulative_http_hard_bytes"]:
            raise TransferLimitExceeded(f"block {block['block_id']} could bring cumulative transfer to {projected_cumulative} > {limits['cumulative_http_hard_bytes']}")
        if estimates["temporary_disk_bytes_high"] > limits["projected_temp_subdivision_trigger_bytes"]:
            raise ResourceLimitExceeded(f"projected temporary disk {estimates['temporary_disk_bytes_high']} exceeds the subdivision trigger; subdivide block {block['block_id']} first")
        free = int(self.config.free_disk_reader(self.paths.root))
        needed = estimates["local_source_bytes_high"] + limits["duckdb_temp_hard_bytes"] + limits["free_disk_margin_bytes"]
        if free < needed:
            raise ResourceLimitExceeded(f"free disk {free} < required {needed} for block {block['block_id']}")
        rss = int(self.config.rss_reader())
        if rss > limits["rss_review_bytes"]:
            raise ResourceLimitExceeded(f"process RSS {rss} already above review limit before block {block['block_id']}")
        return {"free_disk_bytes": free, "required_free_disk_bytes": needed, "rss_bytes_before": rss, "block_http_hard_bytes": hard_block, "cumulative_measured_before": self.measured_transfer_so_far()}

    def run_block(self, block: dict[str, Any]) -> dict[str, Any]:
        block_id = block["block_id"]
        limits = self.plan["limits"]
        preflight = self.preflight(block)
        temporary = self.paths.blocks / f"{TEMPORARY_PREFIX}{block_id}-{uuid.uuid4().hex[:8]}"
        temporary.mkdir()
        duckdb_temp = temporary / "duckdb-temp"
        _event(self.paths, {"event": "block_started", "block_id": block_id, "session_id": self.session_id, "preflight": preflight})
        self.write_status(state="running", current_block=block_id, current_stage="source_identity")
        inflight = None
        if self.config.received_bytes_reader is not None:
            inflight = math.ceil(block["exact_projected_compressed_bytes"] * limits["inflight_received_bytes_hard_ratio"]) + int(limits["inflight_received_bytes_hard_allowance"])
        monitor = _Monitor(self.config, limits, duckdb_temp, inflight, float(limits["per_block_timeout_seconds"]), self.heartbeat)
        if self.config.crash_diagnostics:
            faulthandler.dump_traceback_later(float(limits["per_block_timeout_seconds"]) + self.config.hard_exit_grace_seconds, exit=True)
        try:
            return self._extract_and_commit(block, preflight, temporary, duckdb_temp, monitor, inflight)
        finally:
            monitor.stop()
            if self.config.crash_diagnostics:
                faulthandler.cancel_dump_traceback_later()

    def _extract_and_commit(self, block: dict[str, Any], preflight: dict[str, Any], temporary: Path, duckdb_temp: Path, monitor: _Monitor, inflight: int | None) -> dict[str, Any]:
        block_id = block["block_id"]
        limits = self.plan["limits"]
        connection = duckdb.connect()
        extraction: dict[str, Any] = {}
        try:
            configure_connection(connection, duckdb_temp, memory_limit=self.config.duckdb_memory_limit, threads=self.config.duckdb_threads, max_temp=self.config.duckdb_max_temp_directory_size)
            if self.config.remote:
                connection.execute("LOAD httpfs")
                connection.execute("SET enable_http_metadata_cache = false")
            connection.execute("CALL enable_logging('HTTP')")
            monitor.connection = connection
            monitor.start()
            locations = {shard: self.config.source_locations[shard] for shard in block["shards"]}
            source_identity = verify_source_identity(connection, self.plan, block, locations)
            monitor.raise_if_tripped()
            self.fault_hook("before_copy", block_id)
            self.write_status(current_stage="copy")
            artifact = temporary / SOURCE_FILE
            profile_path = temporary / PROFILE_FILE
            connection.execute("PRAGMA enable_profiling='json'")
            connection.execute(f"PRAGMA profiling_output={_sql_literal(str(profile_path))}")
            paths_sql = "[" + ", ".join(_sql_literal(locations[shard]) for shard in block["shards"]) + "]"
            copy_started = time.monotonic()
            try:
                query, parameters = scoped_source_query(paths_sql, self.plan, block)
                connection.execute(
                    f"COPY ({query}) TO {_sql_literal(str(artifact))} (FORMAT PARQUET, COMPRESSION ZSTD)",
                    parameters,
                )
            except duckdb.InterruptException as error:
                monitor.raise_if_tripped()
                raise ResourceLimitExceeded(f"extraction interrupted: {error}") from error
            except duckdb.Error:
                monitor.raise_if_tripped()
                raise
            extraction["copy_elapsed_seconds"] = time.monotonic() - copy_started
            connection.execute("PRAGMA disable_profiling")
            monitor.raise_if_tripped()
            http_entries = self.config.http_log_reader(connection)
            self.fault_hook("after_copy", block_id)
        finally:
            monitor.connection = None
            connection.close()
        if not profile_path.exists():
            profile_path.write_text(json.dumps({"note": "DuckDB produced no profile"}) + "\n")
        self.write_status(current_stage="validation")
        local = duckdb.connect()
        try:
            configure_connection(local, duckdb_temp, memory_limit=self.config.duckdb_memory_limit, threads=self.config.duckdb_threads, max_temp=self.config.duckdb_max_temp_directory_size)
            monitor.connection = local
            validation = validate_block_artifact(local, artifact, self.plan, block)
            monitor.raise_if_tripped()
            summary = validation["summary"]
            id_range = (summary["invocation_id_min"], summary["invocation_id_max"])
            prior = [(other_id, self.paths.block(other_id) / SOURCE_FILE, tuple(manifest["validation"]["invocation_id_range"])) for other_id, manifest in sorted(self.completed.items())]
            duplicates = cross_block_duplicates(local, artifact, id_range, prior) if summary["request_count"] else {"checked_against": [], "duplicates_total": 0}
            monitor.raise_if_tripped()
        finally:
            monitor.connection = None
            local.close()
        telemetry = monitor.stop()
        if duplicates["duplicates_total"]:
            raise BlockValidationError(f"{duplicates['duplicates_total']} invocation IDs also appear in earlier completed blocks")
        validation["invocation_id_range"] = list(id_range)
        validation["cross_block_duplicates"] = duplicates
        shutil.rmtree(duckdb_temp, ignore_errors=True)
        http_summary = summarize_http_log(http_entries)
        projected = block["exact_projected_compressed_bytes"]
        measured = http_summary["response_content_length_bytes"]
        transfer = {
            "exact_projected_compressed_bytes": projected,
            "http": http_summary,
            "ratio_to_projection": (measured / projected) if projected else None,
            "review_threshold_bytes": math.ceil(projected * limits["per_block_http_review_ratio"]),
            "hard_threshold_bytes": math.ceil(projected * limits["per_block_http_hard_ratio"]),
            "inflight_limit_bytes": inflight,
        }
        atomic_write_json(temporary / HTTP_LOG_FILE, {"entries": http_entries})
        manifest = {
            "block": block,
            "block_spec_sha256": block_spec_sha256(block, self.plan_sha),
            "plan_sha256": self.plan_sha,
            "run_identity_sha256": self.identity_sha,
            "dataset_revision": self.plan["dataset_revision"],
            "chute_id": self.plan["chute_id"],
            "rehash_round": self.plan["rehash_round"],
            "source_identity": source_identity,
            "preflight": preflight,
            "extraction": extraction,
            "telemetry": telemetry,
            "transfer": transfer,
            "artifact": {"file": SOURCE_FILE, "size_bytes": artifact.stat().st_size, "sha256": sha256_file(artifact), "num_rows": validation["summary"]["request_count"]},
            "validation": validation,
            "session_id": self.session_id,
            "completed_at": _utc_now(),
            "host": socket.gethostname(),
            "python": platform.python_version(),
        }
        atomic_write_json(temporary / MANIFEST_FILE, manifest)
        self.fault_hook("after_manifest", block_id)
        marker = {
            "block_id": block_id,
            "plan_sha256": self.plan_sha,
            "run_identity_sha256": self.identity_sha,
            "block_spec_sha256": manifest["block_spec_sha256"],
            "files": {name: {"size_bytes": (temporary / name).stat().st_size, "sha256": sha256_file(temporary / name)} for name in BLOCK_FILES},
            "validated": True,
            "completed_at": _utc_now(),
        }
        atomic_write_json(temporary / MARKER_FILE, marker)
        self.fault_hook("after_marker", block_id)
        final = self.paths.block(block_id)
        if final.exists():
            raise CheckpointValidationError(f"{final} already exists; refusing to overwrite a validated block")
        os.rename(temporary, final)
        _fsync_directory(self.paths.blocks)
        self.completed[block_id] = manifest
        _event(self.paths, {"event": "block_completed", "block_id": block_id, "rows": manifest["artifact"]["num_rows"], "http_bytes": measured, "session_id": self.session_id})
        return manifest

    def record_failure(self, error: BaseException, state: str, block_id: str | None) -> Path:
        self.paths.failures.mkdir(exist_ok=True)
        report = self.paths.failures / f"failure_{datetime.now().strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}.json"
        atomic_write_json(report, {"state": state, "block_id": block_id, "error_type": type(error).__name__, "error": str(error), "traceback": traceback.format_exception(type(error), error, error.__traceback__), "session_id": self.session_id, "at": _utc_now()})
        _event(self.paths, {"event": "failure", "state": state, "block_id": block_id, "error_type": type(error).__name__, "report": report.name})
        return report


def _expand_approved(blocks: Sequence[Mapping[str, Any]], approved: Iterable[str]) -> list[str]:
    ids = [block["block_id"] for block in blocks]
    requested = list(dict.fromkeys(approved))
    selected = []
    for name in requested:
        matches = [block_id for block_id in ids if block_id == name or block_id.startswith(name + ".")]
        if not matches:
            raise ValueError(f"approved block {name} is not in the effective block list {ids}")
        selected.extend(matches)
    return [block_id for block_id in ids if block_id in set(selected)]


def run_blockwise_extraction(
    config: ExtractionConfig,
    run_directory: Path,
    *,
    approved_blocks: Sequence[str],
    fault_hook: FaultHook | None = None,
) -> dict[str, Any]:
    """Extract only the approved blocks; skip verified completed blocks; stop on any stop condition."""
    plan, plan_sha = load_locked_plan(config.plan_path, config.expected_plan_sha256, expected_reconciliation=config.expected_reconciliation)
    paths = _Paths(Path(run_directory))
    paths.root.mkdir(parents=True, exist_ok=True)
    lock = _acquire_lock(paths)
    session = _Session(config, paths, plan, plan_sha, fault_hook)
    crash_handle = None
    previous_handlers: dict[int, Any] = {}
    current: str | None = None
    try:
        if config.crash_diagnostics:
            crash_handle = paths.crash_log.open("a", encoding="utf-8")
            crash_handle.write(f"\n=== session {session.session_id} pid {os.getpid()} started {_utc_now()}\n")
            crash_handle.flush()
            faulthandler.enable(file=crash_handle, all_threads=True)
        if config.install_signal_handlers and threading.current_thread() is threading.main_thread():
            def _terminate(signum: int, _frame: Any) -> None:
                raise TerminationRequested(f"received signal {signal.Signals(signum).name}")

            for signum in (signal.SIGTERM, signal.SIGHUP):
                previous_handlers[signum] = signal.signal(signum, _terminate)
        session.status = {"state": "initializing", "session_id": session.session_id, "pid": os.getpid(), "host": socket.gethostname(), "plan_sha256": plan_sha}
        session.write_status()
        _event(paths, {"event": "session_started", "session_id": session.session_id, "approved_blocks": list(approved_blocks)})
        try:
            session.establish_identity()
            subdivisions = read_subdivisions(paths.root)
            session.blocks = effective_blocks(plan, subdivisions)
            selected = _expand_approved(session.blocks, approved_blocks)
            session.scan()
            coverage = session.coverage()
            stop_state = "stopped_zero_request_day" if coverage["zero_request_full_days"] else None
            new_blocks = []
            for block in session.blocks:
                if stop_state:
                    break
                if block["block_id"] not in selected or block["block_id"] in session.completed:
                    continue
                current = block["block_id"]
                manifest = session.run_block(block)
                new_blocks.append(current)
                current = None
                transfer = manifest["transfer"]
                measured = transfer["http"]["response_content_length_bytes"]
                coverage = session.coverage()
                if coverage["zero_request_full_days"]:
                    stop_state = "stopped_zero_request_day"
                elif measured > transfer["hard_threshold_bytes"]:
                    stop_state = "stopped_transfer_hard_limit"
                elif measured > transfer["review_threshold_bytes"] or transfer["http"]["non_range_get_200_responses"]:
                    stop_state = "stopped_transfer_review"
                elif manifest["telemetry"]["sampled_peak_rss_bytes"] > plan["limits"]["rss_review_bytes"]:
                    stop_state = "stopped_resource_review"
            remaining = [block["block_id"] for block in session.blocks if block["block_id"] not in session.completed]
            result = {
                "plan_sha256": plan_sha,
                "new_blocks": new_blocks,
                "completed_blocks": sorted(session.completed),
                "remaining_blocks": remaining,
                "coverage": coverage,
                "cumulative_measured_http_bytes": session.measured_transfer_so_far(),
            }
            if stop_state:
                result["state"] = stop_state
            elif remaining:
                result["state"] = "approved_blocks_completed"
            else:
                result["state"] = "dataset_complete"
                result["dataset"] = finalize_dataset(session)
            session.write_status(state=result["state"], current_block=None, current_stage=None, **{key: value for key, value in result.items() if key != "state"})
            _event(paths, {"event": "session_finished", "state": result["state"], "new_blocks": new_blocks})
            return result
        except BaseException as error:
            state = "interrupted" if isinstance(error, (TerminationRequested, KeyboardInterrupt)) else "failed"
            report = session.record_failure(error, state, current)
            if current is not None:
                for entry in paths.blocks.glob(f"{TEMPORARY_PREFIX}{current}-*"):
                    session.quarantine(entry, f"{type(error).__name__}: {error}")
            try:
                session.write_status(state=state, failure_report=report.name, current_block=current)
            except OSError:
                pass
            raise
    finally:
        if config.crash_diagnostics:
            faulthandler.cancel_dump_traceback_later()
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
        if crash_handle is not None:
            faulthandler.disable()
            crash_handle.close()
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        lock.close()


def finalize_dataset(session: _Session) -> dict[str, Any]:
    """Cross-block completeness record once every effective block is validated."""
    blocks = session.blocks
    for current, following in zip(blocks, blocks[1:]):
        if current["end_exclusive"] != following["start_inclusive"]:
            raise BlockValidationError("effective blocks are not contiguous")
    if blocks[0]["start_inclusive"] != session.plan["window_start_inclusive"] or blocks[-1]["end_exclusive"] != session.plan["window_end_exclusive"]:
        raise BlockValidationError("effective blocks do not span the window")
    totals = {"request_count": 0, "it_valid_sum": 0, "ot_valid_sum": 0, "invalid_account_rows": 0}
    for block in blocks:
        summary = session.completed[block["block_id"]]["validation"]["summary"]
        totals["request_count"] += summary["request_count"]
        totals["it_valid_sum"] += summary["it_valid_sum"] or 0
        totals["ot_valid_sum"] += summary["ot_valid_sum"] or 0
        totals["invalid_account_rows"] += summary["invalid_account_rows"]
    record = {
        "plan_sha256": session.plan_sha,
        "run_identity_sha256": session.identity_sha,
        "window": [session.plan["window_start_inclusive"], session.plan["window_end_exclusive"]],
        "blocks": [{"block_id": block["block_id"], "source_sha256": session.completed[block["block_id"]]["artifact"]["sha256"], "rows": session.completed[block["block_id"]]["artifact"]["num_rows"]} for block in blocks],
        "totals": totals,
        "coverage": session.coverage(),
        "cross_block_duplicates": "every block was checked exactly against all blocks completed before it",
        "cumulative_measured_http_bytes": session.measured_transfer_so_far(),
        "completed_at": _utc_now(),
    }
    if not session.paths.dataset_complete.exists():
        atomic_write_json(session.paths.dataset_complete, record)
    return record


def read_run_status(run_directory: Path, *, plan: Mapping[str, Any] | None = None, verify: bool = False) -> dict[str, Any]:
    """Durable status from files only; never starts computation."""
    paths = _Paths(Path(run_directory))
    result: dict[str, Any] = {"run_directory": str(paths.root)}
    for label, path in (("status", paths.status), ("identity", paths.identity)):
        result[label] = json.loads(path.read_text()) if path.exists() else None
    result["subdivisions"] = json.loads(paths.subdivisions.read_text()) if paths.subdivisions.exists() else None
    result["completed_block_directories"] = sorted(entry.name for entry in paths.blocks.iterdir() if entry.is_dir() and not entry.name.startswith(TEMPORARY_PREFIX)) if paths.blocks.exists() else []
    result["temporary_block_directories"] = sorted(entry.name for entry in paths.blocks.glob(f"{TEMPORARY_PREFIX}*")) if paths.blocks.exists() else []
    result["quarantined"] = sorted(entry.name for entry in paths.quarantine.iterdir()) if paths.quarantine.exists() else []
    result["failures"] = sorted(entry.name for entry in paths.failures.iterdir()) if paths.failures.exists() else []
    result["dataset_complete"] = paths.dataset_complete.exists()
    if verify and plan is not None and result["identity"]:
        identity_sha = sha256_file(paths.identity)
        plan_sha = result["identity"]["plan_sha256"]
        blocks = {block["block_id"]: block for block in effective_blocks(plan, read_subdivisions(paths.root))}
        checks = {}
        for name in result["completed_block_directories"]:
            directory = paths.block(name)
            try:
                marker = json.loads((directory / MARKER_FILE).read_text())
                ok = (
                    name in blocks
                    and marker["run_identity_sha256"] == identity_sha
                    and marker["block_spec_sha256"] == block_spec_sha256(blocks[name], plan_sha)
                    and all(sha256_file(directory / file) == info["sha256"] for file, info in marker["files"].items())
                )
                checks[name] = "verified" if ok else "MISMATCH"
            except (OSError, KeyError, ValueError) as error:
                checks[name] = f"ERROR: {error}"
        result["verification"] = checks
    return result
