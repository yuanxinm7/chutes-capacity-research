"""Step 6 Gate B: locked plan, pinned model metadata, budgeted four-field scans.

Sequence (one detached process, strictly sequential, durable state on disk):

1. ``metadata``  pinned ``data/chute_models.parquet`` through the Gate A budgeted
   transport (one ``paths-info`` POST + one exact range GET; 250,000-byte body
   budget; ``Content-Range`` checked before any body byte is read; SHA-256
   compared with the repository's LFS object ID, or the Git blob ID).
2. ``round_3``   four-field DuckDB scan of the locked window, written directly as
   an exact chute x account x hour aggregate (no request-level relation or
   timestamp is persisted), then split into valid-account aggregates and
   invalid-account / invalid-chute count buckets.
3. ``round_4``   the same for the round-4 window.
4. ``report``    combined screening report.

Each scan unit writes ``STARTED.json`` before any remote access, ``SCAN_COMPLETE.json``
after the aggregates are persisted and the scan checks pass, and ``COMPLETE.json``
after independent local validation.  On restart a verified ``SCAN_COMPLETE`` is
reused (the remote scan is never repeated); ``STARTED`` without ``SCAN_COMPLETE``
stops for review (a retry needs separate approval).  Any stop writes
``STOPPED.json`` and later sessions refuse to continue past it.

Transfer accounting distinguishes three measurements:
* **DuckDB HTTP log:** the sum of ``Content-Length`` of logged GET responses (the
  budget measure for scans; a header-based figure, not a socket count);
* **application response bodies:** bytes actually read by the metadata transport;
* **machine-wide received bytes** (psutil): includes headers, TLS and unrelated
  traffic; used only as the conservative interruption safeguard.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import socket
import subprocess
import sys
import threading
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import urlencode, urlsplit
from urllib.request import Request

from src import gate_a_inspection as ga
from src import gate_b_screening as gb
from src import machine_state
from src import round_discovery as rd

REPOSITORY = Path(__file__).resolve().parents[1]
PLAN_FORMAT = "chutes-step6-gate-b-plan/1"
RUN_DIRECTORY = "outputs/step_6_gate_b"
FIELDS = ("user_id", "chute_id", "rehash_round", "started_at")
GIB = 2**30

GATE_A = {
    "plan_path": "plans/step_6_gate_a_rounds34_plan.json",
    "plan_sha256": "9d00f39fb17bc280b3f6b613a90e8f6db5b4a66fdd315f6cd570464dd3e2b73b",
    "run_directory": "outputs/step_6_gate_a_rounds34",
    "artifacts": {
        "analysis.json": "bf0d8690bbebf5dcbe8573ece389f803af6cefb89e26a14e81e2438aa18663d3",
        "COMPLETE.json": "b6dc331b0a207493e32062bf9481b611062d77e86d3e1bca14e79bf91470cc89",
        "paths_info.json": "c555776175a5ca6129430de57ea13ed7ac8333e2e87021518457cf0fd8eb886d",
    },
}
ROUND1_CALIBRATION = {
    "path": "outputs/step_6_round1_calibration/round1_screen_calibration.json",
    "sha256": "c19e793825f6d69efb628f4259a7af697d52fec2bd8fed32a9c8589ddeb2d579",
}

# Approved by the user (Gate B authorization); the plan builder recomputes and must match exactly.
APPROVED_WINDOWS = {
    3: {"baseline": ["1970-05-24 00:00:00", "1970-06-21 00:00:00"], "window": ["1970-06-21 00:00:00", "1970-06-28 00:00:00"],
        "row_group_ranges": {"21": "73-135", "22": "0-97"}, "row_group_count": 161, "exact_compressed_bytes_total": 619_118_172},
    4: {"baseline": ["1970-08-23 00:00:00", "1970-09-20 00:00:00"], "window": ["1970-09-20 00:00:00", "1970-09-27 00:00:00"],
        "row_group_ranges": {"34": "66-135", "35": "0-40"}, "row_group_count": 111, "exact_compressed_bytes_total": 431_192_859},
}
BUDGETS = {"round_3_scan": 950_000_000, "round_4_scan": 700_000_000, "metadata": 250_000}
# Interrupt a scan when machine-wide received bytes since its start exceed budget - margin, so that the
# logged HTTP bodies stay below the budget even with sampling delay and an in-flight request.
INTERRUPTION_MARGIN_BYTES = 50_000_000
EXPECTED_HTTP_RATIO_HIGH = 1.28  # largest observed four-field ratio (Step 1.4c)
METADATA_EXPECTATION = {
    "path": "data/chute_models.parquet",
    "size_bytes": 199_541,
    "num_rows": 4_558,
    "num_row_groups": 1,
    "schema": [["chute_id", "string"], ["name", "string"], ["invocation_count", "int64"],
               ["current_estimated_price", "double"], ["supported_gpus", "string"]],
    "source_of_expectation": "Step 1 footer review (65,536-byte range) and Step 1.4c fetch (199,541-byte range response)",
}
RESOURCES = {
    "require_ac_power": True,
    "min_available_bytes": int(2.5 * GIB),
    "critical_pressure_level": machine_state.CRITICAL_PRESSURE_LEVEL,
    "duckdb_memory_limit": "2GB",
    "duckdb_threads": 1,
    "duckdb_max_temp_directory_size": "30GB",
    "duckdb_temp_hard_bytes": 30_000_000_000,
    "projected_temp_review_bytes": 27_000_000_000,
    "projected_temp_high_bytes": 4_000_000_000,
    "free_disk_margin_bytes": 10_000_000_000,
    "rss_review_bytes": 4 * GIB,
    "rss_hard_bytes": 6 * GIB,
    "max_background_received_bytes_per_second": 2_000_000,
    "duplicate_process_patterns": ["run_gate_b_screening", "run_step_5_b3_randomization", "run_step_5_blockwise_extraction",
                                   "run_gate_a_round_discovery", "run_step_2_full_request_extract"],
    "scan_timeout_seconds": 3600,
    "monitor_sample_interval_seconds": 0.5,
    "preflight_wait_seconds": 60,
    "preflight_max_wait_seconds": 6 * 3600,
    "notes": "DuckDB memory_limit is a buffer-manager setting, not a hard process cap. Machine-wide received bytes "
             "include unrelated traffic and TLS/headers and can overshoot while a request is in flight; they are an "
             "interruption safeguard, not an exact HTTP cap.",
}
METADATA_TRANSPORT_LIMITS = {
    "max_cumulative_response_body_bytes": BUDGETS["metadata"],
    "max_application_requests": 2,
    "footer_review_bytes": BUDGETS["metadata"],  # largest range request that may be sent
    "footer_cap_bytes": BUDGETS["metadata"],
    "paths_info_max_body_bytes": 65_536,
    "max_redirect_hops_per_request": 1,
    "max_redirect_hops_total": 1,
    "allowed_request_hosts": ["huggingface.co"],
    "allowed_redirect_hosts": ["us.aws.cdn.hf.co"],
    "http_timeout_seconds": 60,
    "automatic_retries": 0,
}
FINGERPRINTED_FILES = (
    "src/gate_b_screening.py",
    "src/gate_b_execution.py",
    "scripts/run_gate_b_screening.py",
    "src/gate_a_inspection.py",
    "src/round_discovery.py",
    "src/machine_state.py",
    "src/process_sampler.py",
    "src/blockwise_extraction.py",
    "src/checkpointed_rotation.py",
    "src/dataset_catalog.py",
)
PRESERVED_ROOTS = ("outputs", "plans", "reference")
AGGREGATE_FILES = ("account_hour.parquet", "invalid_account_hour.parquet", "invalid_chute_hour.parquet")
AGGREGATE_SCHEMAS = {
    "account_hour.parquet": [["chute_id", "string"], ["user_id", "string"], ["hour_start", "timestamp[us]"], ["invocation_rows", "int64"]],
    "invalid_account_hour.parquet": [["chute_id", "string"], ["account_status", "string"], ["hour_start", "timestamp[us]"], ["invocation_rows", "int64"]],
    "invalid_chute_hour.parquet": [["chute_status", "string"], ["account_status", "string"], ["hour_start", "timestamp[us]"], ["invocation_rows", "int64"]],
}
EXPECTED_PHYSICAL_TYPES = {"user_id": "BYTE_ARRAY", "chute_id": "BYTE_ARRAY", "rehash_round": "INT32", "started_at": "INT64"}
EXPECTED_SOURCE_COLUMNS = ["invocation_id", "function_name", "chute_id", "user_id", "rehash_round", "instance_id",
                           "started_at", "completed_at", "it", "ot", "ct", "ttft"]


class GateBStop(RuntimeError):
    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind = kind


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def canonical_json(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, indent=2, default=str).encode() + b"\n"


def atomic_write(path: Path, data: bytes) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_json(path: Path, value: Any) -> None:
    atomic_write(path, canonical_json(value))


def _ts(text: str) -> datetime:
    return datetime.fromisoformat(text)


def code_fingerprints(root: Path = REPOSITORY) -> dict[str, str]:
    return {name: sha256_file(root / name) for name in FINGERPRINTED_FILES}


def file_record(path: Path) -> dict[str, Any]:
    return {"size_bytes": path.stat().st_size, "sha256": sha256_file(path)}


def preservation_snapshot(root: Path = REPOSITORY, exclude: Sequence[str] = (RUN_DIRECTORY,)) -> dict[str, list]:
    """Size and SHA-256 of every existing file under the preserved roots (Gate B outputs excluded)."""
    out: dict[str, list] = {}
    excluded = [root / e for e in exclude]
    for name in PRESERVED_ROOTS:
        base = root / name
        if not base.exists():
            continue
        for path in sorted(base.rglob("*")):
            if not path.is_file() or any(ex == path or ex in path.parents for ex in excluded):
                continue
            out[str(path.relative_to(root))] = [path.stat().st_size, sha256_file(path)]
    return out


def compare_snapshot(before: Mapping[str, list], after: Mapping[str, list]) -> dict[str, Any]:
    changed = sorted(k for k in before if k in after and before[k] != after[k])
    missing = sorted(k for k in before if k not in after)
    added = sorted(k for k in after if k not in before)
    return {"files_checked": len(before), "changed": changed, "missing": missing, "added_since_snapshot": added,
            "preserved": not changed and not missing}


# ---------------------------------------------------------------------------
# Plan
# ---------------------------------------------------------------------------


def _gate_a_row_groups(root: Path) -> tuple[list[rd.RowGroup], dict[str, Any]]:
    run_dir = root / GATE_A["run_directory"]
    for name, digest in GATE_A["artifacts"].items():
        actual = sha256_file(run_dir / name)
        if actual != digest:
            raise ga.PlanError(f"Gate A artifact {name} SHA-256 {actual} != {digest}")
    plan_a = ga.load_locked_plan(root / GATE_A["plan_path"], GATE_A["plan_sha256"], root)
    groups = ga.all_row_groups(plan_a, run_dir, root)
    if rd.find_anomalies(groups):
        raise ga.PlanError("Gate A metadata now reports anomalies")
    return groups, plan_a


def _row_group_table(groups: Sequence[rd.RowGroup], keys: Sequence[str]) -> list[dict[str, Any]]:
    by_key = {rg.key: rg for rg in groups}
    return [{"key": k, "shard": by_key[k].shard, "index": by_key[k].index, "num_rows": by_key[k].num_rows,
             "started_at_min": by_key[k].started_at_min.isoformat(sep=" "),
             "started_at_max": by_key[k].started_at_max.isoformat(sep=" "),
             "rehash_round_min": by_key[k].rehash_round_min, "rehash_round_max": by_key[k].rehash_round_max,
             "compressed_bytes": {f: by_key[k].compressed_column_sizes[f] for f in FIELDS}} for k in keys]


def build_plan(root: Path = REPOSITORY, snapshot_sha256: str | None = None) -> dict[str, Any]:
    groups, plan_a = _gate_a_row_groups(root)
    paths_info = {item["path"]: item for item in json.loads((root / GATE_A["run_directory"] / "paths_info.json").read_text())}
    template = plan_a["resolve_url_template"]
    rounds = {}
    for number, approved in APPROVED_WINDOWS.items():
        start, end = (_ts(t) for t in approved["window"])
        if end - start != timedelta(minutes=rd.WINDOW_MINUTES):
            raise ga.PlanError("window is not exactly 10,080 minutes")
        selection = rd.select_window(groups, number)
        if selection["status"] != "locked" or [selection["window"]["start_inclusive"], selection["window"]["end_exclusive"]] != approved["window"] \
                or [selection["baseline"]["start_inclusive"], selection["baseline"]["end_exclusive"]] != approved["baseline"]:
            raise ga.PlanError(f"round {number}: Gate A window rule no longer reproduces the approved window")
        projection = rd.interval_projection(groups, start, end)
        for key in ("row_group_ranges", "row_group_count", "exact_compressed_bytes_total"):
            if projection[key] != approved[key]:
                raise ga.PlanError(f"round {number}: {key} {projection[key]} != approved {approved[key]}")
        if projection["all_round_values_in_overlapping_row_groups"] != [number]:
            raise ga.PlanError(f"round {number}: overlapping row groups are not pure")
        table = _row_group_table(groups, projection["row_group_keys"])
        interior = [r for r in table if _ts(r["started_at_min"]) >= start and _ts(r["started_at_max"]) < end]
        shards = []
        for shard in projection["shards"]:
            path = ga.shard_path(shard)
            info = paths_info[path]
            shards.append({"shard": shard, "path": path, "url": template.format(path=path) + "?download=true",
                           "size_bytes": info["size"], "lfs_sha256": (info.get("lfs") or {}).get("oid"), "num_row_groups": 136})
        budget = BUDGETS[f"round_{number}_scan"]
        exact = projection["exact_compressed_bytes_total"]
        expected_high = math.ceil(exact * EXPECTED_HTTP_RATIO_HIGH) + 2_000_000  # + footers/HEADs
        interrupt_at = budget - INTERRUPTION_MARGIN_BYTES
        if expected_high > budget or expected_high > interrupt_at:
            raise ga.PlanError(f"round {number}: expected high transfer {expected_high} not covered by the budget/margin")
        rounds[str(number)] = {
            "rehash_round": number,
            "window_start_inclusive": approved["window"][0],
            "window_end_exclusive": approved["window"][1],
            "window_minutes": rd.WINDOW_MINUTES,
            "reserved_baseline_not_acquired": approved["baseline"],
            "predicate": "started_at >= window_start AND started_at < window_end AND rehash_round = r",
            "shards": shards,
            "row_group_ranges": projection["row_group_ranges"],
            "row_group_count": projection["row_group_count"],
            "row_groups": table,
            "boundary_row_groups": projection["boundary_row_groups_extending_outside_interval"],
            "rows_in_overlapping_row_groups_upper_bound": projection["exact_all_chute_rows_in_overlapping_row_groups"],
            "rows_in_interior_row_groups_lower_bound": sum(r["num_rows"] for r in interior),
            "exact_compressed_bytes_by_field": projection["exact_compressed_bytes_by_field"],
            "exact_compressed_bytes_total": exact,
            "transfer_budget_bytes": budget,
            "expected_http_bytes_high": expected_high,
            "machine_wide_interrupt_bytes": interrupt_at,
        }
    calibration = root / ROUND1_CALIBRATION["path"]
    if sha256_file(calibration) != ROUND1_CALIBRATION["sha256"]:
        raise ga.PlanError("round-1 calibration artifact changed")
    return {
        "plan_format": PLAN_FORMAT,
        "gate": "Step 6 Gate B: four-field diversified-model screening of the locked round-3 and round-4 windows",
        "dataset_repository": plan_a["dataset_repository"],
        "dataset_revision": plan_a["dataset_revision"],
        "paths_info_url": plan_a["paths_info_url"],
        "resolve_url_template": template,
        "fields": list(FIELDS),
        "expected_source_columns": EXPECTED_SOURCE_COLUMNS,
        "expected_physical_types": EXPECTED_PHYSICAL_TYPES,
        "identifier_validity": "non-null and length(trim(x)) > 0; valid identifiers kept exactly (Step 1.4 convention)",
        "aggregation": "exact count(*) by chute_id x valid user_id x date_trunc('hour', started_at); invalid-account rows as "
                       "chute x status x hour buckets; invalid-chute rows as status x status x hour buckets; no raw invalid "
                       "identifiers, no request-level rows and no individual timestamps persisted",
        "rounds": rounds,
        "execution_order": ["metadata", "round_3", "round_4", "report"],
        "budgets": dict(BUDGETS, total_new_gate_b=sum(BUDGETS.values())),
        "budget_measure": {"scan": "sum of Content-Length of DuckDB-logged GET responses (all attempts, incl. footer reads)",
                           "metadata": "application response-body bytes read by the budgeted transport"},
        "interruption_margin_bytes": INTERRUPTION_MARGIN_BYTES,
        "metadata": dict(METADATA_EXPECTATION, transport_limits=METADATA_TRANSPORT_LIMITS,
                         url=template.format(path=METADATA_EXPECTATION["path"])),
        "resources": RESOURCES,
        "criteria": {"primary": {"min_accounts": 10_000, "max_largest_share": "1/5", "max_top10_share": "1/2",
                                 "min_median_daily_accounts": 2_000, "valid_rows_all_seven_days": True},
                     "secondary": {"min_accounts": 5_000, "max_largest_share": "1/5", "max_top10_share": "1/2",
                                   "min_median_daily_accounts": 1_000, "valid_rows_all_seven_days": True},
                     "near_threshold": "exactly one numerical criterion missed, within 10% relative, all others met, coverage met",
                     "invalid_account_flag": "invalid-account rows > 1% of observed rows",
                     "ranking": ["distinct_valid_accounts desc", "observed_invocation_rows desc", "chute_id asc"],
                     "shortlist": "top 10 union primary union secondary union near-threshold"},
        "prior_service_evidence": {k: list(v) for k, v in gb.PRIOR_SERVICE_EVIDENCE.items()},
        "round1_calibration": ROUND1_CALIBRATION,
        "gate_a_provenance": GATE_A,
        "preservation_snapshot_sha256": snapshot_sha256,
        "code_fingerprints": code_fingerprints(root),
        "run_directory": RUN_DIRECTORY,
        "automatic_retries": 0,
    }


def load_locked_plan(path: Path, expected_sha256: str, root: Path = REPOSITORY) -> dict[str, Any]:
    data = Path(path).read_bytes()
    actual = hashlib.sha256(data).hexdigest()
    if actual != expected_sha256:
        raise ga.PlanError(f"plan SHA-256 {actual} != expected {expected_sha256}")
    plan = json.loads(data)
    if plan.get("plan_format") != PLAN_FORMAT:
        raise ga.PlanError("unsupported plan format")
    current = code_fingerprints(root)
    if plan["code_fingerprints"] != current:
        raise ga.PlanError(f"code changed since the plan was locked: {sorted(k for k in current if plan['code_fingerprints'].get(k) != current[k])}")
    rebuilt = build_plan(root, plan["preservation_snapshot_sha256"])
    if canonical_json(rebuilt) != canonical_json(plan):
        raise ga.PlanError("plan no longer reproduces from Gate A metadata")
    return plan


# ---------------------------------------------------------------------------
# Unit state
# ---------------------------------------------------------------------------


@dataclass
class Unit:
    root: Path

    def __post_init__(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)

    started = property(lambda self: self.root / "STARTED.json")
    scan_complete = property(lambda self: self.root / "SCAN_COMPLETE.json")
    complete = property(lambda self: self.root / "COMPLETE.json")
    stopped = property(lambda self: self.root / "STOPPED.json")

    def verify_marker(self, marker: Path, plan_sha256: str) -> dict[str, Any] | None:
        if not marker.exists():
            return None
        record = json.loads(marker.read_text())
        if record.get("plan_sha256") != plan_sha256:
            raise GateBStop("identity", f"{marker} belongs to a different plan")
        for name, expected in record["files"].items():
            path = self.root / name
            if not path.is_file() or file_record(path) != expected:
                raise GateBStop("artifact_integrity", f"{self.root.name}/{name} does not match {marker.name}")
        return record

    def write_marker(self, marker: Path, plan_sha256: str, names: Sequence[str], **extra: Any) -> dict[str, Any]:
        record = {"plan_sha256": plan_sha256, "files": {n: file_record(self.root / n) for n in names}, "at": _now(), **extra}
        write_json(marker, record)
        return record


class Events:
    def __init__(self, path: Path):
        self.path = path

    def write(self, event: str, **data: Any) -> None:
        line = json.dumps({"at": _now(), "event": event, **data}, sort_keys=True, default=str) + "\n"
        with open(self.path, "a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())


# ---------------------------------------------------------------------------
# 1. Pinned model metadata
# ---------------------------------------------------------------------------


def git_blob_sha1(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def retrieve_metadata(plan: Mapping[str, Any], unit: Unit, *, open_request: Callable[[Request], Any] | None = None) -> dict[str, Any]:
    """One paths-info POST and one exact range GET under the 250,000-byte body budget."""
    import pyarrow.parquet as pq

    spec = plan["metadata"]
    limits_plan = {"limits": spec["transport_limits"]}
    journal = ga.Journal(unit.root / "http_journal.jsonl")
    if journal.events():
        raise GateBStop("retry_requires_approval", "metadata journal already has requests from an earlier attempt")
    counters = ga.Counters()
    transport = ga.BudgetedTransport(ga.Limits.from_plan(limits_plan), journal, counters, open_request)
    body = urlencode([("paths", spec["path"]), ("expand", "false")]).encode()
    request = Request(plan["paths_info_url"], data=body, method="POST",
                      headers={"Content-Type": "application/x-www-form-urlencoded", "Accept-Encoding": "identity"})
    response = transport(request)
    try:
        info_bytes = response.read(spec["transport_limits"]["paths_info_max_body_bytes"] + 1)
    finally:
        response.close()
    info = json.loads(info_bytes)
    write_json(unit.root / "paths_info.json", info)
    entries = [e for e in info if isinstance(e, dict) and e.get("path") == spec["path"]] if isinstance(info, list) else []
    if len(entries) != 1 or entries[0].get("type") != "file":
        raise GateBStop("metadata_discrepancy", f"paths-info did not return exactly one file entry for {spec['path']}")
    entry = entries[0]
    size = int(entry["size"])
    if size != spec["size_bytes"]:
        raise GateBStop("metadata_discrepancy", f"pinned metadata size {size} != expected {spec['size_bytes']}; not downloaded")
    range_request = Request(spec["url"], headers={"Range": f"bytes=0-{size - 1}", "Accept-Encoding": "identity"})
    response = transport(range_request)
    try:
        content_range = response.headers.get("Content-Range")
        if content_range != f"bytes 0-{size - 1}/{size}":
            raise GateBStop("network_anomaly", f"unexpected Content-Range {content_range!r}; body not read")
        chunks = []
        while True:
            chunk = response.read(65_536)
            if not chunk:
                break
            chunks.append(chunk)
    finally:
        response.close()
    data = b"".join(chunks)
    if len(data) != size:
        raise GateBStop("network_anomaly", f"read {len(data)} bytes, expected {size}")
    sha256 = hashlib.sha256(data).hexdigest()
    lfs = entry.get("lfs") or {}
    if lfs.get("oid"):
        identity = {"method": "lfs_sha256", "expected": lfs["oid"], "observed": sha256}
    else:
        identity = {"method": "git_blob_sha1", "expected": entry.get("oid"), "observed": git_blob_sha1(data)}
    if identity["expected"] != identity["observed"]:
        raise GateBStop("metadata_discrepancy", f"artifact identity mismatch: {identity}")
    target = unit.root / "chute_models.parquet"
    atomic_write(target, data)
    metadata = pq.read_metadata(target)
    schema = [[f.name, str(f.type)] for f in metadata.schema.to_arrow_schema()]
    if schema != spec["schema"] or metadata.num_rows != spec["num_rows"] or metadata.num_row_groups != spec["num_row_groups"]:
        raise GateBStop("metadata_discrepancy", f"metadata schema/rows differ: {schema}, {metadata.num_rows} rows")
    table = pq.read_table(target)
    index = gb.metadata_index(table.to_pylist())
    counters = ga.Counters.from_journal(journal.events())
    record = {
        "url": ga._redact(spec["url"]), "dataset_revision": plan["dataset_revision"], "paths_info_entry": entry,
        "content_range": content_range, "size_bytes": size, "sha256": sha256, "identity_check": identity,
        "schema": schema, "num_rows": metadata.num_rows, "num_row_groups": metadata.num_row_groups,
        "duplicate_chute_id_keys": index["duplicate_keys"], "null_chute_id_rows": index["null_key_rows"],
        "transfer": {"application_requests": counters.application_requests, "redirect_hops": counters.redirect_hops,
                     "response_body_bytes": counters.body_bytes, "incomplete_exchanges": counters.incomplete_exchanges,
                     "budget_bytes": spec["transport_limits"]["max_cumulative_response_body_bytes"]},
        "note": "Pinned dataset table; not equivalent to the paper-code repository CSV. No service-category field.",
    }
    write_json(unit.root / "metadata_record.json", record)
    return record


# ---------------------------------------------------------------------------
# 2. Four-field scan
# ---------------------------------------------------------------------------


def aggregate_sql(paths_sql: str) -> str:
    valid_chute = "(chute_id IS NOT NULL AND length(trim(chute_id)) > 0)"
    valid_user = "(user_id IS NOT NULL AND length(trim(user_id)) > 0)"
    return f"""
        SELECT
            CASE WHEN {valid_chute} THEN chute_id END AS chute_id,
            CASE WHEN chute_id IS NULL THEN 'null' WHEN {valid_chute} THEN 'valid' ELSE 'blank' END AS chute_status,
            CASE WHEN {valid_user} THEN user_id END AS user_id,
            CASE WHEN user_id IS NULL THEN 'null' WHEN {valid_user} THEN 'valid' ELSE 'blank' END AS account_status,
            date_trunc('hour', started_at) AS hour_start,
            count(*)::BIGINT AS invocation_rows
        FROM read_parquet({paths_sql})
        WHERE started_at >= ? AND started_at < ? AND rehash_round = ?
        GROUP BY ALL
    """


def configure(connection: Any, temp_directory: Path, resources: Mapping[str, Any]) -> None:
    temp_directory.mkdir(parents=True, exist_ok=True)
    connection.execute(f"SET threads = {int(resources['duckdb_threads'])}")
    connection.execute("SET memory_limit = ?", [resources["duckdb_memory_limit"]])
    connection.execute("SET max_temp_directory_size = ?", [resources["duckdb_max_temp_directory_size"]])
    connection.execute("SET temp_directory = ?", [str(temp_directory)])
    connection.execute("SET enable_progress_bar = false")


def verify_source_identity(connection: Any, spec: Mapping[str, Any], plan: Mapping[str, Any]) -> dict[str, Any]:
    """Footer-only comparison of every planned row group (row count and four-field sizes) and physical types."""
    planned = {(r["shard"], r["index"]): r for r in spec["row_groups"]}
    checked = []
    for shard in spec["shards"]:
        rows = connection.execute(
            "SELECT row_group_id, row_group_num_rows, path_in_schema, type, total_compressed_size "
            f"FROM parquet_metadata({gb._lit(shard['url'])})").fetchall()
        groups = sorted({int(r[0]) for r in rows})
        if len(groups) != shard["num_row_groups"]:
            raise GateBStop("schema", f"shard {shard['shard']} has {len(groups)} row groups")
        columns_rg0 = [r[2] for r in rows if int(r[0]) == 0]
        if columns_rg0 != plan["expected_source_columns"]:
            raise GateBStop("schema", f"shard {shard['shard']} columns {columns_rg0} differ from the approved schema")
        verified = 0
        for rg_id, num_rows, column, physical, size in rows:
            if column in EXPECTED_PHYSICAL_TYPES and str(physical) != EXPECTED_PHYSICAL_TYPES[column]:
                raise GateBStop("schema", f"{column} physical type {physical}")
            item = planned.get((shard["shard"], int(rg_id)))
            if item is None or column not in FIELDS:
                continue
            if int(num_rows) != item["num_rows"] or int(size) != item["compressed_bytes"][column]:
                raise GateBStop("source_identity", f"{item['key']}.{column} footer differs from the plan")
            verified += 1
        expected = sum(1 for r in spec["row_groups"] if r["shard"] == shard["shard"]) * len(FIELDS)
        if verified != expected:
            raise GateBStop("source_identity", f"shard {shard['shard']}: verified {verified} of {expected} column chunks")
        checked.append({"shard": shard["shard"], "row_groups_in_file": len(groups), "column_chunks_verified": verified})
    return {"shards": checked}


def http_log(connection: Any) -> list[dict[str, Any]]:
    from src.blockwise_extraction import duckdb_http_log

    entries = duckdb_http_log(connection)
    for entry in entries:
        entry["url"] = ga._redact(entry.get("url") or "")
    return entries


def summarize_http(entries: Sequence[Mapping[str, Any]], allowed_paths: Sequence[str]) -> dict[str, Any]:
    by_status: dict[str, int] = {}
    get_bytes = 0
    full_gets, unexpected_urls, non_206_gets = [], [], []
    for entry in entries:
        method = str(entry.get("method", "")).upper()
        status = str(entry.get("status"))
        by_status[f"{method} {status}"] = by_status.get(f"{method} {status}", 0) + 1
        path = urlsplit(entry.get("url") or "").path
        if not any(path.endswith(p) for p in allowed_paths):
            unexpected_urls.append(entry.get("url"))
        if method == "GET":
            get_bytes += int(entry.get("content_length") or 0)
            if not entry.get("range"):
                full_gets.append(entry)
            elif "206" not in status and "PartialContent" not in status:
                non_206_gets.append(entry)
    return {"requests": len(entries), "by_method_status": by_status, "get_content_length_bytes": get_bytes,
            "non_range_gets": len(full_gets), "range_gets_not_206": len(non_206_gets),
            "unexpected_urls": sorted(set(map(str, unexpected_urls))),
            "measurement_note": "Sum of Content-Length of DuckDB-logged GET responses; a header-based figure, not a socket count."}


def profile_scan_nodes(profile: Mapping[str, Any]) -> list[dict[str, Any]]:
    found = []

    def walk(node: Mapping[str, Any]) -> None:
        if node.get("name") == "READ_PARQUET" or (node.get("extra_info") or {}).get("Function") == "READ_PARQUET":
            found.append({k: node.get(k) for k in ("rows_scanned", "row_groups_scanned", "total_row_groups_to_scan",
                                                    "bytes_scanned", "intermediate_rows")})
        for child in node.get("children", []) or []:
            walk(child)

    for node in profile.get("operator", []) or []:
        walk(node)
    return found


class ScanMonitor:
    """Samples RSS, DuckDB scratch bytes, machine-wide received bytes and memory pressure; interrupts DuckDB."""

    def __init__(self, resources: Mapping[str, Any], temp_directory: Path, interrupt_received_bytes: int, *,
                 rss_reader: Callable[[], int] | None = None, received_reader: Callable[[], int] | None = None,
                 pressure_reader: Callable[[], int | None] | None = None, heartbeat: Callable[[], None] | None = None):
        import psutil

        self.resources, self.temp_directory, self.limit = resources, temp_directory, interrupt_received_bytes
        self.rss_reader = rss_reader or (lambda: psutil.Process().memory_info().rss)
        self.received_reader = received_reader or (lambda: int(psutil.net_io_counters().bytes_recv))
        self.pressure_reader = pressure_reader or machine_state.pressure_level
        self.heartbeat = heartbeat or (lambda: None)
        self.connection = None
        self.reason: str | None = None
        self.kind: str | None = None
        self.peak_rss = self.peak_temp = self.peak_received = 0
        self.max_pressure: int | None = None
        self.received_start = self.received_reader()
        self.started = time.monotonic()
        self._last_pressure = 0.0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="gate-b-monitor", daemon=True)

    def check(self) -> None:
        from src.checkpointed_rotation import _directory_bytes

        rss = int(self.rss_reader())
        temp = _directory_bytes(self.temp_directory)
        received = int(self.received_reader()) - self.received_start
        self.peak_rss, self.peak_temp, self.peak_received = max(self.peak_rss, rss), max(self.peak_temp, temp), max(self.peak_received, received)
        if time.monotonic() - self._last_pressure >= 2.0:
            self._last_pressure = time.monotonic()
            level = self.pressure_reader()
            if level is not None:
                self.max_pressure = level if self.max_pressure is None else max(self.max_pressure, level)
        reason = kind = None
        if rss > self.resources["rss_hard_bytes"]:
            reason, kind = f"process RSS {rss} exceeded the hard stop {self.resources['rss_hard_bytes']}", "resource"
        elif temp > self.resources["duckdb_temp_hard_bytes"]:
            reason, kind = f"DuckDB temporary bytes {temp} exceeded {self.resources['duckdb_temp_hard_bytes']}", "resource"
        elif self.max_pressure is not None and self.max_pressure >= self.resources["critical_pressure_level"]:
            reason, kind = "critical system memory pressure", "resource"
        elif received > self.limit:
            reason, kind = f"machine-wide received bytes {received} exceeded the interruption threshold {self.limit}", "transfer"
        elif time.monotonic() - self.started > self.resources["scan_timeout_seconds"]:
            reason, kind = f"scan exceeded {self.resources['scan_timeout_seconds']} s", "resource"
        if reason and self.reason is None:
            self.reason, self.kind = reason, kind
            if self.connection is not None:
                try:
                    self.connection.interrupt()
                except Exception:  # noqa: BLE001
                    pass

    def raise_if_tripped(self) -> None:
        self.check()
        if self.reason:
            raise GateBStop(f"{self.kind}_limit", self.reason)

    def _run(self) -> None:
        last = 0.0
        while not self._stop.wait(self.resources["monitor_sample_interval_seconds"]):
            self.check()
            if time.monotonic() - last >= 10:
                last = time.monotonic()
                try:
                    self.heartbeat()
                except OSError:
                    pass

    def start(self) -> None:
        self.check()
        self._thread.start()

    def stop(self) -> dict[str, Any]:
        from src.checkpointed_rotation import measured_peak_rss_bytes

        self._stop.set()
        if self._thread.ident is not None:
            self._thread.join(timeout=10)
        self.check()
        return {"sampled_peak_rss_bytes": self.peak_rss, "lifetime_peak_rss_bytes_ru_maxrss": measured_peak_rss_bytes(),
                "sampled_peak_duckdb_temp_bytes": self.peak_temp, "machine_wide_received_bytes_delta": self.peak_received,
                "max_memory_pressure_level": self.max_pressure, "elapsed_seconds": time.monotonic() - self.started,
                "notes": "periodic samples; spikes between samples can be missed; received bytes are machine-wide."}


def split_aggregate(connection: Any, raw: Path, unit_root: Path) -> dict[str, int]:
    """Write the three retained aggregate artifacts from the raw scan aggregate (local only)."""
    src = f"read_parquet({gb._lit(str(raw))})"
    targets = {
        "account_hour.parquet": f"SELECT chute_id, user_id, hour_start, invocation_rows FROM {src} "
                                "WHERE chute_status = 'valid' AND account_status = 'valid' ORDER BY chute_id, user_id, hour_start",
        "invalid_account_hour.parquet": f"SELECT chute_id, account_status, hour_start, sum(invocation_rows)::BIGINT AS invocation_rows FROM {src} "
                                        "WHERE chute_status = 'valid' AND account_status <> 'valid' GROUP BY ALL ORDER BY ALL",
        "invalid_chute_hour.parquet": f"SELECT chute_status, account_status, hour_start, sum(invocation_rows)::BIGINT AS invocation_rows FROM {src} "
                                      "WHERE chute_status <> 'valid' GROUP BY ALL ORDER BY ALL",
    }
    counts = {}
    for name, query in targets.items():
        tmp = unit_root / f".{name}.tmp"
        connection.execute(f"COPY ({query}) TO {gb._lit(str(tmp))} (FORMAT PARQUET, COMPRESSION ZSTD)")
        os.replace(tmp, unit_root / name)
        counts[name] = connection.execute(f"SELECT count(*) FROM read_parquet({gb._lit(str(unit_root / name))})").fetchone()[0]
    return counts


def aggregate_checks(connection: Any, unit_root: Path, spec: Mapping[str, Any], profile_nodes: Sequence[Mapping[str, Any]],
                     raw_total: int) -> dict[str, Any]:
    """Conservation and integrity checks on the persisted aggregates (local only)."""
    import pyarrow.parquet as pq

    out: dict[str, Any] = {"schemas": {}}
    for name, expected in AGGREGATE_SCHEMAS.items():
        schema = [[f.name, str(f.type)] for f in pq.read_schema(unit_root / name)]
        out["schemas"][name] = schema
        if schema != expected:
            raise GateBStop("aggregate_validation", f"{name} schema {schema} != {expected}")
    start, end = spec["window_start_inclusive"], spec["window_end_exclusive"]
    totals = {}
    for name in AGGREGATE_FILES:
        path = gb._lit(str(unit_root / name))
        total, lo, hi, bad = connection.execute(
            f"SELECT coalesce(sum(invocation_rows), 0)::BIGINT, min(hour_start), max(hour_start), "
            f"count(*) FILTER (WHERE invocation_rows <= 0 OR hour_start < TIMESTAMP '{start}' OR hour_start >= TIMESTAMP '{end}' "
            f"OR date_trunc('hour', hour_start) <> hour_start) FROM read_parquet({path})").fetchone()
        totals[name] = int(total)
        if bad:
            raise GateBStop("aggregate_validation", f"{name}: {bad} rows outside the window, unaligned or non-positive")
    account = gb._lit(str(unit_root / "account_hour.parquet"))
    nulls, dupes = connection.execute(
        f"SELECT count(*) FILTER (WHERE chute_id IS NULL OR user_id IS NULL OR length(trim(user_id)) = 0 OR length(trim(chute_id)) = 0), "
        f"(SELECT count(*) FROM (SELECT 1 FROM read_parquet({account}) GROUP BY chute_id, user_id, hour_start HAVING count(*) > 1)) "
        f"FROM read_parquet({account})").fetchone()
    if nulls or dupes:
        raise GateBStop("aggregate_validation", f"account_hour has {nulls} invalid identifiers and {dupes} duplicate keys")
    grand = sum(totals.values())
    lower, upper = spec["rows_in_interior_row_groups_lower_bound"], spec["rows_in_overlapping_row_groups_upper_bound"]
    scanned = sum(int(n.get("rows_scanned") or 0) for n in profile_nodes) if profile_nodes else None
    row_groups = sum(int(n.get("row_groups_scanned") or 0) for n in profile_nodes) if profile_nodes else None
    out.update({
        "invocation_rows_by_artifact": totals, "in_window_invocation_rows": grand, "raw_aggregate_rows_total": raw_total,
        "footer_lower_bound_interior_row_groups": lower, "footer_upper_bound_overlapping_row_groups": upper,
        "duckdb_profile_rows_scanned": scanned, "duckdb_profile_row_groups_scanned": row_groups,
        "planned_row_groups": spec["row_group_count"],
    })
    if grand != raw_total:
        raise GateBStop("aggregate_validation", f"split artifacts {grand} != raw aggregate {raw_total}")
    if not lower <= grand <= upper:
        raise GateBStop("aggregate_validation", f"in-window rows {grand} outside footer bounds [{lower}, {upper}]")
    if scanned is not None and scanned != grand:
        raise GateBStop("aggregate_validation", f"DuckDB rows scanned {scanned} != aggregate total {grand}")
    out["checks_passed"] = True
    return out


def machine_gate(plan: Mapping[str, Any], unit: Unit, events: Events, *, gate_reader: Callable[[], tuple[dict, list]] | None = None,
                 sleep: Callable[[float], None] = time.sleep, required_free_disk: int = 0) -> dict[str, Any]:
    """Wait (without relaxing anything) until every machine condition holds, up to the approved maximum."""
    resources = plan["resources"]
    gate = machine_state.MachineGate(
        min_available_bytes=resources["min_available_bytes"], min_free_disk_bytes=required_free_disk,
        disk_path=str(unit.root), duplicate_patterns=resources["duplicate_process_patterns"],
        max_background_received_bytes_per_second=resources["max_background_received_bytes_per_second"],
        require_ac_power=resources["require_ac_power"])
    reader = gate_reader or (lambda: machine_state.check(gate))
    waited = 0.0
    while True:
        state, failures = reader()
        events.write("machine_gate", unit=unit.root.name, state=state, failures=failures)
        if not failures:
            return state
        if waited >= resources["preflight_max_wait_seconds"]:
            raise GateBStop("machine_gate", f"machine conditions not met after {waited:.0f} s: {failures}")
        sleep(resources["preflight_wait_seconds"])
        waited += resources["preflight_wait_seconds"]


def run_scan(plan: Mapping[str, Any], plan_sha256: str, number: int, unit: Unit, events: Events, *,
             remote: bool = True, gate_reader: Callable[[], tuple[dict, list]] | None = None,
             monitor_factory: Callable[..., ScanMonitor] = ScanMonitor, http_log_reader: Callable[[Any], list] = http_log,
             start_sampler: bool = True, identity_check: bool = True) -> dict[str, Any]:
    """Remote four-field scan of one locked window, persisted as exact aggregates."""
    import duckdb

    spec = plan["rounds"][str(number)]
    resources = plan["resources"]
    if spec["exact_compressed_bytes_total"] > spec["transfer_budget_bytes"]:
        raise GateBStop("budget", "exact projection exceeds the budget")
    if resources["projected_temp_high_bytes"] > resources["projected_temp_review_bytes"]:
        raise GateBStop("resource", "projected temporary disk exceeds the review threshold")
    required_disk = resources["duckdb_temp_hard_bytes"] + resources["free_disk_margin_bytes"]
    state = machine_gate(plan, unit, events, gate_reader=gate_reader, required_free_disk=required_disk)
    write_json(unit.started, {"plan_sha256": plan_sha256, "round": number, "at": _now(), "pid": os.getpid(), "machine_state": state})
    events.write("scan_started", round=number)
    sampler = None
    if start_sampler:
        sampler = subprocess.Popen([sys.executable, "-m", "src.process_sampler", str(os.getpid()), str(unit.root),
                                    str(unit.root / "telemetry.csv"), "2"], cwd=str(REPOSITORY),
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and sampler.poll() is None:
            if (unit.root / "telemetry.csv").exists() and (unit.root / "telemetry.csv").stat().st_size > 0:
                break
            time.sleep(0.1)
        events.write("sampler_started", round=number, running=sampler.poll() is None,
                     writing=(unit.root / "telemetry.csv").exists())
    try:
        return _scan_after_start(plan, plan_sha256, number, unit, events, spec, resources, state, sampler,
                                 monitor_factory, http_log_reader, remote, identity_check)
    finally:
        if sampler is not None and sampler.poll() is None:
            sampler.terminate()


def _scan_after_start(plan, plan_sha256, number, unit, events, spec, resources, state, sampler,
                      monitor_factory, http_log_reader, remote, identity_check) -> dict[str, Any]:
    import duckdb

    temp = unit.root / "duckdb-temp"
    tmp_dir = unit.root / "tmp"
    tmp_dir.mkdir(exist_ok=True)
    raw = tmp_dir / "raw_aggregate.parquet"
    profile_path = unit.root / "profile.json"
    heartbeat = lambda: write_json(unit.root / "heartbeat.json", {"at": _now(), "pid": os.getpid()})  # noqa: E731
    monitor = monitor_factory(resources, temp, spec["machine_wide_interrupt_bytes"], heartbeat=heartbeat)
    connection = duckdb.connect()
    entries: list[dict[str, Any]] = []
    identity: dict[str, Any] = {}
    started = time.monotonic()
    try:
        configure(connection, temp, resources)
        if remote:
            connection.execute("LOAD httpfs")
            connection.execute("SET enable_http_metadata_cache = false")
        connection.execute("CALL enable_logging('HTTP')")
        monitor.connection = connection
        monitor.start()
        if identity_check:
            identity = verify_source_identity(connection, spec, plan)
            monitor.raise_if_tripped()
        connection.execute("PRAGMA enable_profiling='json'")
        connection.execute(f"PRAGMA profiling_output={gb._lit(str(profile_path))}")
        paths_sql = "[" + ", ".join(gb._lit(s["url"]) for s in spec["shards"]) + "]"
        query_started = time.monotonic()
        try:
            connection.execute(f"COPY ({aggregate_sql(paths_sql)}) TO {gb._lit(str(raw))} (FORMAT PARQUET, COMPRESSION ZSTD)",
                               [_ts(spec["window_start_inclusive"]), _ts(spec["window_end_exclusive"]), number])
        except duckdb.Error as error:
            monitor.raise_if_tripped()
            raise GateBStop("scan_error", f"DuckDB scan failed: {error}") from error
        query_seconds = time.monotonic() - query_started
        connection.execute("PRAGMA disable_profiling")
        monitor.raise_if_tripped()
        entries = http_log_reader(connection)
    finally:
        monitor.connection = None
        telemetry = monitor.stop()
        if not entries:
            try:
                entries = http_log_reader(connection)
            except Exception:  # noqa: BLE001
                entries = []
        write_json(unit.root / "http_log.json", {"entries": entries})
        connection.close()
    http = summarize_http(entries, [s["path"] for s in spec["shards"]])
    budget = spec["transfer_budget_bytes"]
    profile = json.loads(profile_path.read_text()) if profile_path.exists() else {}
    nodes = profile_scan_nodes(profile)
    local = duckdb.connect()
    try:
        configure(local, temp, resources)
        raw_total = int(local.execute(f"SELECT coalesce(sum(invocation_rows), 0)::BIGINT FROM read_parquet({gb._lit(str(raw))})").fetchone()[0])
        split = split_aggregate(local, raw, unit.root)
        checks = aggregate_checks(local, unit.root, spec, nodes, raw_total)
    finally:
        local.close()
    raw.unlink()
    shutil.rmtree(tmp_dir, ignore_errors=True)
    shutil.rmtree(temp, ignore_errors=True)
    if sampler is not None:  # telemetry covers the scan and the local split; stopped before any marker hashes it
        sampler.terminate()
        try:
            sampler.wait(timeout=10)
        except subprocess.TimeoutExpired:
            sampler.kill()
    review: list[str] = []
    if http["get_content_length_bytes"] > budget:
        review.append(f"logged HTTP {http['get_content_length_bytes']} exceeded the budget {budget}")
    if http["non_range_gets"] or http["range_gets_not_206"]:
        review.append("unexpected full-file or non-206 GET responses")
    if http["unexpected_urls"]:
        review.append(f"unexpected URLs {http['unexpected_urls']}")
    if checks["duckdb_profile_row_groups_scanned"] is not None and checks["duckdb_profile_row_groups_scanned"] != spec["row_group_count"]:
        review.append(f"DuckDB scanned {checks['duckdb_profile_row_groups_scanned']} row groups; plan {spec['row_group_count']}")
    if telemetry["sampled_peak_rss_bytes"] > resources["rss_review_bytes"]:
        review.append("sampled peak RSS above the 4 GiB review threshold")
    manifest = {
        "round": number, "plan_sha256": plan_sha256, "window": [spec["window_start_inclusive"], spec["window_end_exclusive"]],
        "fields": list(FIELDS), "source_identity": identity, "query_seconds": query_seconds,
        "scan_elapsed_seconds": time.monotonic() - started, "telemetry": telemetry,
        "transfer": {"exact_projected_compressed_bytes": spec["exact_compressed_bytes_total"], "budget_bytes": budget,
                     "http": http, "ratio_to_projection": http["get_content_length_bytes"] / spec["exact_compressed_bytes_total"],
                     "machine_wide_received_bytes_delta": telemetry["machine_wide_received_bytes_delta"],
                     "machine_wide_interrupt_bytes": spec["machine_wide_interrupt_bytes"],
                     "io_total_bytes_read_duckdb": (profile.get("io") or {}).get("total_bytes_read")},
        "duckdb_profile_read_parquet": nodes, "aggregate_rows": split, "checks": checks, "review_items": review,
        "machine_state_before": state, "host": socket.gethostname(), "python": platform.python_version(),
        "duckdb_version": duckdb.__version__,
    }
    write_json(unit.root / "scan_manifest.json", manifest)
    names = list(AGGREGATE_FILES) + ["scan_manifest.json", "http_log.json"] + (["profile.json"] if profile_path.exists() else [])
    unit.write_marker(unit.scan_complete, plan_sha256, names, round=number)
    events.write("scan_completed", round=number, http_bytes=http["get_content_length_bytes"], rows=checks["in_window_invocation_rows"],
                 review_items=review)
    if review:
        raise GateBStop("review", f"round {number}: " + "; ".join(review))
    return manifest


# ---------------------------------------------------------------------------
# 3. Independent validation and screening
# ---------------------------------------------------------------------------


def validate_and_screen(plan: Mapping[str, Any], plan_sha256: str, number: int, unit: Unit, metadata_path: Path,
                        metadata_provenance: str) -> dict[str, Any]:
    import duckdb
    import pyarrow.parquet as pq

    spec = plan["rounds"][str(number)]
    start = _ts(spec["window_start_inclusive"])
    paths = {name.removesuffix(".parquet"): str(unit.root / name) for name in AGGREGATE_FILES}
    connection = duckdb.connect()
    try:
        configure(connection, unit.root / "duckdb-temp-validate", plan["resources"])
        primary = gb.compute_metrics_duckdb(connection, paths, start)
    finally:
        connection.close()
        shutil.rmtree(unit.root / "duckdb-temp-validate", ignore_errors=True)
    independent = gb.compute_metrics_arrow(paths, start)
    differences = gb.compare_metrics(primary, independent)
    screening = gb.screen(primary, start)
    screening_independent = gb.screen(independent, start)
    ranking_equal = [r["chute_id"] for r in screening["ranking"]] == [r["chute_id"] for r in screening_independent["ranking"]]
    status_equal = [(r["classification"]["status"], r["classification"]["near_threshold_categories"]) for r in screening["ranking"]] == \
                   [(r["classification"]["status"], r["classification"]["near_threshold_categories"]) for r in screening_independent["ranking"]]
    index = gb.metadata_index(pq.read_table(metadata_path).to_pylist())
    matches = gb.match_metadata([r["chute_id"] for r in screening["ranking"]], index, metadata_provenance)
    matches_independent = gb.match_metadata([r["chute_id"] for r in screening_independent["ranking"]], index, metadata_provenance)
    for row in screening["ranking"]:
        row.update(matches[row["chute_id"]])
    scan = json.loads((unit.root / "scan_manifest.json").read_text())
    totals_ok = screening["totals"]["in_window_invocation_rows"] == scan["checks"]["in_window_invocation_rows"]
    validation = {
        "implementations": ["duckdb", "pyarrow"], "metric_differences": differences, "ranking_identical": ranking_equal,
        "classification_identical": status_equal, "metadata_matching_identical": matches == matches_independent,
        "totals_match_scan_manifest": totals_ok,
        "duplicate_account_hour_keys": primary["duplicate_account_hour_keys"],
        "verifies": ["exact conservation of retained invocation-row counts", "weekly, daily and hourly distinct-account counts",
                     "invalid-account accounting", "concentration statistics and denominators", "HHI and effective accounts",
                     "classification, near-threshold status and ranking", "metadata matching"],
        "relies_on_remote_scan": ["correct four-field projection, window and round predicates, and validity coding during the "
                                  "one remote scan (supported by footer bounds, DuckDB scan counts and footer identity checks)"],
        "does_not_verify": ["unique invocations (invocation_id not read)", "missing-token status (token fields not read)"],
    }
    validation["passed"] = not differences and ranking_equal and status_equal and validation["metadata_matching_identical"] \
        and totals_ok and primary["duplicate_account_hour_keys"] == 0
    write_json(unit.root / "validation.json", validation)
    if not validation["passed"]:
        raise GateBStop("aggregate_validation", f"round {number}: independent recomputation differs: {differences[:20]}")
    screening["round"] = number
    screening["window"] = [spec["window_start_inclusive"], spec["window_end_exclusive"]]
    write_json(unit.root / "screening.json", screening)
    names = list(AGGREGATE_FILES) + ["scan_manifest.json", "http_log.json", "validation.json", "screening.json"]
    names += [n for n in ("profile.json", "telemetry.csv") if (unit.root / n).exists()]
    unit.write_marker(unit.complete, plan_sha256, names, round=number,
                      aggregate_rows={n: pq.read_metadata(unit.root / n).num_rows for n in AGGREGATE_FILES})
    return screening


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def _record_stop(unit: Unit, events: Events, stop: BaseException) -> None:
    kind = getattr(stop, "kind", type(stop).__name__)
    write_json(unit.stopped, {"kind": kind, "reason": str(stop), "at": _now(),
                              "traceback": traceback.format_exception(type(stop), stop, stop.__traceback__)})
    events.write("stopped", unit=unit.root.name, kind=kind, reason=str(stop))


def run_all(plan: Mapping[str, Any], plan_sha256: str, run_directory: Path, *, open_request: Callable[[Request], Any] | None = None,
            report_builder: Callable[..., dict[str, Any]] | None = None, **scan_kwargs: Any) -> dict[str, Any]:
    run_directory.mkdir(parents=True, exist_ok=True)
    events = Events(run_directory / "events.jsonl")
    lock = run_directory / "run.lock"
    if lock.exists():
        try:
            pid = int(json.loads(lock.read_text())["pid"])
        except (ValueError, KeyError, json.JSONDecodeError) as error:
            raise GateBStop("lock", "unreadable run lock") from error
        if pid != os.getpid() and ga._pid_alive(pid):
            raise GateBStop("lock", f"another Gate B process (pid {pid}) holds the run lock")
        lock.unlink()
    fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    with os.fdopen(fd, "w") as handle:
        json.dump({"pid": os.getpid(), "at": _now()}, handle)
    status_path = run_directory / "run_status.json"
    try:
        for unit_name in plan["execution_order"]:
            if (run_directory / unit_name / "STOPPED.json").exists():
                raise GateBStop("previous_stop", f"{unit_name} stopped earlier; review required before continuing")
        events.write("session_started", pid=os.getpid(), plan_sha256=plan_sha256)
        # 1. metadata
        meta = Unit(run_directory / "metadata")
        write_json(status_path, {"state": "running", "unit": "metadata", "at": _now()})
        try:
            if meta.verify_marker(meta.complete, plan_sha256) is None:
                record = retrieve_metadata(plan, meta, open_request=open_request)
                meta.write_marker(meta.complete, plan_sha256, ["chute_models.parquet", "metadata_record.json", "paths_info.json", "http_journal.jsonl"])
                events.write("metadata_completed", sha256=record["sha256"], body_bytes=record["transfer"]["response_body_bytes"])
        except BaseException as stop:
            _record_stop(meta, events, stop)
            raise
        metadata_record = json.loads((meta.root / "metadata_record.json").read_text())
        provenance = f"{plan['dataset_repository']}@{plan['dataset_revision']}:{plan['metadata']['path']} sha256={metadata_record['sha256']}"
        # 2-3. scans, strictly sequential
        for number in (3, 4):
            unit = Unit(run_directory / f"round_{number}")
            write_json(status_path, {"state": "running", "unit": unit.root.name, "at": _now()})
            try:
                if unit.verify_marker(unit.complete, plan_sha256) is not None:
                    continue
                if unit.verify_marker(unit.scan_complete, plan_sha256) is None:
                    if unit.started.exists():
                        raise GateBStop("retry_requires_approval", f"round {number}: an earlier remote attempt did not complete")
                    run_scan(plan, plan_sha256, number, unit, events, **scan_kwargs)
                validate_and_screen(plan, plan_sha256, number, unit, meta.root / "chute_models.parquet", provenance)
                events.write("round_completed", round=number)
            except BaseException as stop:
                _record_stop(unit, events, stop)
                raise
        # 4. report
        report_unit = Unit(run_directory / "report")
        write_json(status_path, {"state": "running", "unit": "report", "at": _now()})
        try:
            builder = report_builder or build_report
            report = builder(plan, plan_sha256, run_directory)
        except BaseException as stop:
            _record_stop(report_unit, events, stop)
            raise
        write_json(status_path, {"state": "complete", "at": _now()})
        events.write("session_completed")
        return report
    except GateBStop as stop:
        write_json(status_path, {"state": "stopped", "kind": stop.kind, "reason": str(stop), "at": _now()})
        raise
    finally:
        if lock.exists():
            lock.unlink()


# ---------------------------------------------------------------------------
# 4. Report
# ---------------------------------------------------------------------------

COMPARISON_KEYS = ("distinct_valid_accounts", "valid_account_invocation_rows", "largest_account_share", "top10_account_share",
                   "hhi", "effective_accounts", "median_daily_distinct_valid_accounts", "min_daily_distinct_valid_accounts",
                   "max_daily_distinct_valid_accounts")


def round1_profiles(root: Path = REPOSITORY) -> dict[str, Any]:
    path = root / ROUND1_CALIBRATION["path"]
    if sha256_file(path) != ROUND1_CALIBRATION["sha256"]:
        raise GateBStop("artifact_integrity", "round-1 calibration artifact changed")
    halves = json.loads(path.read_text())["halves"]
    out = {}
    for name, h in halves.items():
        out[name] = {
            "window": [h["window_start_inclusive"], h["window_end_exclusive"]],
            "distinct_valid_accounts": h["distinct_valid_accounts"], "valid_account_invocation_rows": h["valid_account_requests"],
            "largest_account_share": h["largest_account_share"], "top10_account_share": h["top10_share"], "hhi": h["hhi"],
            "effective_accounts": h["effective_accounts"], "median_daily_distinct_valid_accounts": h["median_daily_active_accounts"],
            "min_daily_distinct_valid_accounts": h["min_daily_active_accounts"], "max_daily_distinct_valid_accounts": h["max_daily_active_accounts"],
            "median_hourly_distinct_valid_accounts_midpoint": h["hourly"]["median_hourly_active_accounts_midpoint"],
            "max_hourly_distinct_valid_accounts": h["hourly"]["max_hourly_active_accounts"],
            "share_in_busiest_24_individual_hours": h["hourly"]["share_of_requests_in_busiest_24_individual_hours"],
            "zero_activity_hours": h["hourly"]["zero_activity_hours"], "status": h["classification"]["status"],
            "basis": "offered-demand derivative of DeepSeek-V3-0324, round 1 (valid-account rows; zero invalid rows)",
        }
    return out


def _row_view(row: Mapping[str, Any], diagnostics: Mapping[str, Any] | None) -> dict[str, Any]:
    keys = ("rank", "chute_id", "model_name", "supported_gpus", "metadata_status", "service_type_status", "observed_invocation_rows",
            "valid_account_invocation_rows", "invalid_account_invocation_rows", "null_account_invocation_rows", "blank_account_invocation_rows",
            "distinct_valid_accounts", "largest_account_invocation_rows", "largest_account_share", "top10_account_invocation_rows",
            "top10_account_share", "top10_accounts_used", "hhi", "effective_accounts", "concentration_denominator_rows",
            "median_daily_distinct_valid_accounts", "min_daily_distinct_valid_accounts", "max_daily_distinct_valid_accounts",
            "daily_distinct_valid_accounts", "daily_observed_invocation_rows", "all_seven_days_observed_rows", "all_seven_days_valid_account_rows")
    view = {k: row.get(k) for k in keys}
    c = row["classification"]
    view.update(status=c["status"], near_threshold_categories=c["near_threshold_categories"],
                near_threshold_criteria={k: c[k]["near_threshold_criterion"] for k in ("primary", "secondary") if c[k]["near_threshold"]},
                failing_primary=c["primary"]["failing_numerical_criteria"], failing_secondary=c["secondary"]["failing_numerical_criteria"],
                invalid_account_share=c["invalid_account_share"], account_validity_uncertain=c["account_validity_uncertain"])
    if diagnostics is not None:
        view["hourly"] = {k: v for k, v in diagnostics.items() if k not in ("hourly_distinct_valid_accounts",)}
    return view


UNDEFINABLE = ("largest_account_share", "top10_account_share", "hhi", "effective_accounts", "invalid_account_share")


def _flat(view: Mapping[str, Any]) -> dict[str, Any]:
    """Parquet-friendly row: nested values as JSON text; 'undefined' metrics as null (reason kept in JSON outputs)."""
    out = {}
    for key, value in view.items():
        if isinstance(value, (list, dict)):
            out[key] = json.dumps(value, sort_keys=True)
        elif key in UNDEFINABLE:
            out[key] = None if isinstance(value, str) else float(value)
        elif key.startswith("median_") and value is not None:
            out[key] = float(value)
        else:
            out[key] = value
    return out


def build_report(plan: Mapping[str, Any], plan_sha256: str, run_directory: Path, root: Path = REPOSITORY) -> dict[str, Any]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    report_dir = run_directory / "report"
    report_dir.mkdir(exist_ok=True)
    meta = json.loads((run_directory / "metadata" / "metadata_record.json").read_text())
    calibration = round1_profiles(root)
    rounds = {}
    for number in (3, 4):
        unit = Unit(run_directory / f"round_{number}")
        marker = unit.verify_marker(unit.complete, plan_sha256)
        if marker is None:
            raise GateBStop("incomplete", f"round {number} is not complete")
        screening = json.loads((unit.root / "screening.json").read_text())
        scan = json.loads((unit.root / "scan_manifest.json").read_text())
        validation = json.loads((unit.root / "validation.json").read_text())
        ranking = screening["ranking"]
        diag = screening["shortlist_hourly_diagnostics"]
        view = lambda r: _row_view(r, diag.get(r["chute_id"]))  # noqa: E731
        pq.write_table(pa.Table.from_pylist([_flat(_row_view(r, None)) for r in ranking]), report_dir / f"ranking_round_{number}.parquet")
        write_json(report_dir / f"ranking_round_{number}.json", [view(r) for r in ranking])
        qualified = [r for r in ranking if r["classification"]["status"] != "not_qualified"]
        telemetry_summary = None
        if (unit.root / "telemetry.csv").exists():
            from src.process_sampler import summarize
            telemetry_summary = summarize(unit.root / "telemetry.csv")
        motivating = next((r for r in ranking if r["chute_id"] == gb.MOTIVATING_CHUTE_ID), None)
        same_name = [r["chute_id"] for r in ranking if r.get("model_name") == "deepseek-ai/DeepSeek-V3-0324"]
        rounds[str(number)] = {
            "window": screening["window"],
            "counts": dict(screening["counts"],
                           unmatched_metadata=sum(r["metadata_status"] == "unmatched" for r in ranking),
                           ambiguous_metadata=sum(r["metadata_status"] == "ambiguous_duplicate_key" for r in ranking)),
            "totals": screening["totals"], "invalid_chute_rows": screening["invalid_chute_rows"],
            "top10": [view(r) for r in ranking[:10]],
            "primary": [view(r) for r in ranking if r["classification"]["status"] == "primary"],
            "secondary": [view(r) for r in ranking if r["classification"]["status"] == "secondary"],
            "near_threshold": [view(r) for r in ranking if r["classification"]["near_threshold_categories"]],
            "shortlist": screening["shortlist"],
            "unmatched_metadata_chute_ids": [r["chute_id"] for r in ranking if r["metadata_status"] == "unmatched"],
            "ambiguous_metadata_chute_ids": [r["chute_id"] for r in ranking if r["metadata_status"] == "ambiguous_duplicate_key"],
            "motivating_chute_154ad01c": view(motivating) if motivating else "not observed in this window",
            "chute_ids_with_metadata_name_deepseek_v3_0324": same_name,
            "comparison_with_round1": [{"chute_id": r["chute_id"], "model_name": r.get("model_name"), "status": r["classification"]["status"],
                                        **{k: r.get(k) for k in COMPARISON_KEYS},
                                        "median_hourly_distinct_valid_accounts_midpoint": diag[r["chute_id"]]["median_hourly_distinct_valid_accounts_midpoint"],
                                        "share_in_busiest_24_individual_hours": diag[r["chute_id"]]["share_of_observed_rows_in_busiest_24_individual_hours"],
                                        "effective_accounts_relative_to_round1_halves": [r["effective_accounts"] / calibration[h]["effective_accounts"] for h in calibration],
                                        "accounts_relative_to_round1_halves": [r["distinct_valid_accounts"] / calibration[h]["distinct_valid_accounts"] for h in calibration]}
                                       for r in qualified],
            "execution": {"transfer": scan["transfer"], "telemetry": scan["telemetry"], "external_sampler": telemetry_summary,
                          "query_seconds": scan["query_seconds"], "scan_elapsed_seconds": scan["scan_elapsed_seconds"],
                          "aggregate_rows": scan["aggregate_rows"], "checks": scan["checks"], "review_items": scan["review_items"],
                          "persistent_aggregate_bytes": sum((unit.root / n).stat().st_size for n in AGGREGATE_FILES),
                          "artifact_checksums": marker["files"]},
            "validation": validation,
        }
    snapshot_path = run_directory / "preservation_snapshot_before.json"
    preservation = {"note": "snapshot unavailable"}
    if snapshot_path.exists():
        before = json.loads(snapshot_path.read_text())
        preservation = compare_snapshot(before, preservation_snapshot(root))
        preservation["snapshot_sha256"] = sha256_file(snapshot_path)
    events_path = run_directory / "events.jsonl"
    stops = [json.loads(line) for line in events_path.read_text().splitlines() if '"stopped"' in line] if events_path.exists() else []
    report = {
        "plan_sha256": plan_sha256, "dataset_revision": plan["dataset_revision"], "metadata": meta, "round1_calibration": calibration,
        "rounds": rounds, "preservation": preservation, "stop_events": stops,
        "total_logged_transfer_bytes": {"metadata_response_bodies": meta["transfer"]["response_body_bytes"],
                                        "round_3_http": rounds["3"]["execution"]["transfer"]["http"]["get_content_length_bytes"],
                                        "round_4_http": rounds["4"]["execution"]["transfer"]["http"]["get_content_length_bytes"]},
        "limitations": [
            "Account counts are within-round pseudonymous identifiers, not verified distinct customers; accounts are not linked across rounds.",
            "Accounts are not necessarily independent demand sources; weekly distinct accounts do not measure simultaneous activity.",
            "Counts are observed invocation rows (not deduplicated by invocation_id) and may include failed or rate-limited requests.",
            "Invocation-count diversity is not token-demand or GPU-work diversity; missing-token status is not identified by four fields.",
            "Service type is unverified unless prior evidence covers the exact chute_id and metadata name; supported_gpus is not serving hardware.",
            "Timestamps are normalized; windows are not calendar dates. Criteria are operational screening thresholds.",
        ],
    }
    report["total_logged_transfer_bytes"]["sum"] = sum(report["total_logged_transfer_bytes"].values())
    write_json(report_dir / "screening_report.json", report)
    names = ["screening_report.json", "ranking_round_3.parquet", "ranking_round_4.parquet", "ranking_round_3.json", "ranking_round_4.json"]
    Unit(report_dir).write_marker(report_dir / "COMPLETE.json", plan_sha256, names)
    return report
