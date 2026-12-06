"""Step 6 Gate C: launcher for the two approved 14-day candidate acquisitions.

A thin, candidate-locked wrapper around the unchanged round-2 block-wise
checkpointed extractor (:func:`src.blockwise_extraction.run_blockwise_extraction`).
It adds only what the user's Gate C authorization requires and the extractor does not
already do:

* exact identity checks of each locked plan (SHA-256, chute, round, window, blocks,
  schema, limits) against constants approved by the user;
* a strict global block order R3 b1 -> R3 b2 -> R4 b1 -> R4 b2, one block per
  extractor session;
* a machine gate before each block (AC power, available memory, pressure, swap
  recorded, disk, duplicate processes, competing network traffic);
* a combined cumulative HTTP cap across both candidates (logged extractor HTTP of
  completed blocks; any failed or quarantined attempt stops for review because its
  transfer is not represented in completed manifests);
* exact first-week reconciliation with the Gate B aggregates before a second week;
* for round 4, a recorded service-characterization decision before its second week.

All records are durable under the Git-excluded ``outputs/step_6_gate_c/acquisition``.
"""

from __future__ import annotations

import hashlib
import json
import math
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from src import blockwise_extraction as bx
from src import machine_state

REPOSITORY = Path(__file__).resolve().parents[1]
RUNS_ROOT = "outputs/step_6_gate_c/acquisition"
COMBINED_HTTP_CAP = 10_373_777_445  # approved active budget (not the 15.04e9 ceiling)
SEQUENCE: tuple[tuple[int, str], ...] = ((3, "b1"), (3, "b2"), (4, "b1"), (4, "b2"))
GIB = 2**30

APPROVED: dict[int, dict[str, Any]] = {
    3: {
        "plan_path": "plans/step_6_gate_c_round3_14day_extract_plan.json",
        "plan_sha256": "8f3bf6e2b16a4ce1e53973287ec786555e1ba584ae76f1a0a717e4c0c26fbc78",
        "chute_id": "154ad01c-a431-5744-83c8-651215124360",
        "model_name": "deepseek-ai/DeepSeek-V3-0324",
        "rehash_round": 3,
        "window": ("1970-06-21 00:00:00", "1970-07-05 00:00:00"),
        "blocks": {"b1": ("1970-06-21 00:00:00", "1970-06-28 00:00:00"), "b2": ("1970-06-28 00:00:00", "1970-07-05 00:00:00")},
        "expected_reconciliation": {"unique_overlapping_row_groups": 286, "single_pass_projected_compressed_bytes": 4_343_997_912,
                                    "block_total_projected_compressed_bytes": 4_359_668_254, "boundary_reread_bytes": 15_670_342},
        "cumulative_http_hard_bytes": 5_885_552_142,
        "gate_b_screening": "outputs/step_6_gate_b/round_3/screening.json",
        "gate_b_screening_sha256": "5197bad2",  # prefix recorded in research_notes; full file hash checked via COMPLETE.json
    },
    4: {
        "plan_path": "plans/step_6_gate_c_round4_14day_extract_plan.json",
        "plan_sha256": "a0c02e658fe75d605f247f1d07201d11df432b1c905c355c8fd915dbda568e78",
        "chute_id": "0df3133d-c477-56d2-b4db-f2093bb150a1",
        "model_name": "deepseek-ai/DeepSeek-V3-0324-TEE",
        "rehash_round": 4,
        "window": ("1970-09-20 00:00:00", "1970-10-04 00:00:00"),
        "blocks": {"b1": ("1970-09-20 00:00:00", "1970-09-27 00:00:00"), "b2": ("1970-09-27 00:00:00", "1970-10-04 00:00:00")},
        "expected_reconciliation": {"unique_overlapping_row_groups": 219, "single_pass_projected_compressed_bytes": 3_266_321_966,
                                    "block_total_projected_compressed_bytes": 3_281_360_514, "boundary_reread_bytes": 15_038_548},
        "cumulative_http_hard_bytes": 4_429_836_693,
        "gate_b_screening": "outputs/step_6_gate_b/round_4/screening.json",
        "gate_b_screening_sha256": "0a39504e",
    },
}
APPROVED_LIMITS = {
    "per_block_http_review_ratio": 1.28,
    "per_block_http_hard_ratio": 1.50,
    "inflight_received_bytes_hard_ratio": 1.60,
    "inflight_received_bytes_hard_allowance": 268_435_456,
    "rss_review_bytes": 4 * GIB,
    "rss_hard_bytes": 6 * GIB,
    "duckdb_temp_hard_bytes": 30_000_000_000,
    "projected_temp_subdivision_trigger_bytes": 27_000_000_000,
    "free_disk_margin_bytes": 10_000_000_000,
    "per_block_timeout_seconds": 7200,
    "duckdb_threads": 1,
}
MACHINE = {
    "min_available_bytes": int(2.5 * GIB),
    "max_background_received_bytes_per_second": 2_000_000,
    "require_ac_power": True,
    "duplicate_process_patterns": ["run_gate_c_acquisition", "run_step_5_blockwise_extraction", "run_gate_b_screening",
                                   "run_step_5_b3_randomization", "run_gate_a_round_discovery", "run_step_2_full_request_extract"],
    "wait_seconds": 60,
    "max_wait_seconds": 1800,
}


class GateCStop(RuntimeError):
    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind = kind


def _utc() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(json.dumps(value, sort_keys=True, indent=2, default=str).encode() + b"\n")
    tmp.replace(path)


@dataclass
class Layout:
    root: Path

    @property
    def base(self) -> Path:
        return self.root / RUNS_ROOT

    def run_dir(self, number: int) -> Path:
        return self.base / f"round_{number}"

    def reconciliation(self, number: int) -> Path:
        return self.base / f"round_{number}_first_week_reconciliation.json"

    @property
    def service_decision(self) -> Path:
        return self.base / "round_4_service_characterization_decision.json"

    @property
    def events(self) -> Path:
        return self.base / "driver_events.jsonl"

    def event(self, **record: Any) -> None:
        self.base.mkdir(parents=True, exist_ok=True)
        record["at"] = _utc()
        with self.events.open("a") as handle:
            handle.write(json.dumps(record, sort_keys=True, default=str) + "\n")


# ---------------------------------------------------------------------------
# Plan identity
# ---------------------------------------------------------------------------


def verify_candidate_plan(number: int, root: Path = REPOSITORY, approved: Mapping[int, Mapping[str, Any]] = APPROVED) -> tuple[dict[str, Any], str]:
    """Load the locked plan and check every approved identity field; raise GateCStop on any difference."""
    if number not in approved:
        raise GateCStop("unapproved_candidate", f"round {number} is not an approved candidate")
    spec = approved[number]
    try:
        plan, sha = bx.load_locked_plan(root / spec["plan_path"], spec["plan_sha256"], expected_reconciliation=spec["expected_reconciliation"])
    except Exception as error:  # noqa: BLE001 - any failure is a plan-identity stop
        raise GateCStop("plan_identity", f"round {number}: locked plan failed verification: {error}") from error
    checks = {
        "chute_id": (plan["chute_id"], spec["chute_id"]),
        "model_name": (plan["model_name"], spec["model_name"]),
        "rehash_round": (plan["rehash_round"], spec["rehash_round"]),
        "window": ((plan["window_start_inclusive"], plan["window_end_exclusive"]), tuple(spec["window"])),
        "blocks": ({b["block_id"]: (b["start_inclusive"], b["end_exclusive"]) for b in plan["blocks"]},
                   {k: tuple(v) for k, v in spec["blocks"].items()}),
        "projected_columns": (list(plan["projected_columns"]), list(bx.SOURCE_COLUMNS)),
        "expected_arrow_types": (dict(plan["expected_arrow_types"]), dict(bx.SOURCE_ARROW_TYPES)),
        "dataset": ((plan["dataset_repository"], plan["dataset_revision"]),
                    ("harvardMadsys/chutes_metadata", "85722e694bf7bb8a5a5ccdf70424fa5998372467")),
        "cumulative_http_hard_bytes": (plan["limits"]["cumulative_http_hard_bytes"], spec["cumulative_http_hard_bytes"]),
        "window_minutes": ((datetime.fromisoformat(plan["window_end_exclusive"]) - datetime.fromisoformat(plan["window_start_inclusive"])) // timedelta(minutes=1), 20_160),
    }
    checks.update({f"limit:{k}": (plan["limits"].get(k), v) for k, v in APPROVED_LIMITS.items()})
    differences = {k: {"plan": a, "approved": b} for k, (a, b) in checks.items() if a != b}
    if differences:
        raise GateCStop("plan_identity", f"round {number}: plan differs from the approved specification: {differences}")
    return plan, sha


def source_locations(plan: Mapping[str, Any]) -> dict[int, str]:
    base = f"https://huggingface.co/datasets/{plan['dataset_repository']}/resolve/{plan['dataset_revision']}"
    return {item["shard"]: f"{base}/{item['path']}?download=true" for item in plan["shard_files"]}


# ---------------------------------------------------------------------------
# Durable state
# ---------------------------------------------------------------------------


def completed_blocks(run_dir: Path) -> dict[str, dict[str, Any]]:
    """Manifests of blocks that carry a completion marker (the extractor re-verifies hashes itself)."""
    out = {}
    blocks = run_dir / bx.BLOCKS_DIRECTORY
    if blocks.exists():
        for entry in sorted(blocks.iterdir()):
            if entry.is_dir() and not entry.name.startswith(bx.TEMPORARY_PREFIX) and (entry / bx.MARKER_FILE).is_file():
                out[entry.name] = json.loads((entry / bx.MANIFEST_FILE).read_text())
    return out


def unresolved_attempts(run_dir: Path) -> list[str]:
    """Failed, quarantined or in-progress attempts: their transfer is not in any completed manifest."""
    found = []
    for name in ("quarantine", "failures"):
        directory = run_dir / name
        if directory.exists() and any(directory.iterdir()):
            found.append(f"{run_dir.name}/{name}")
    blocks = run_dir / bx.BLOCKS_DIRECTORY
    if blocks.exists():
        found += [f"{run_dir.name}/{e.name}" for e in blocks.iterdir() if e.name.startswith(bx.TEMPORARY_PREFIX)]
    status = run_dir / "run_status.json"
    if status.exists() and json.loads(status.read_text()).get("state") in ("failed", "interrupted"):
        found.append(f"{run_dir.name}/run_status={json.loads(status.read_text())['state']}")
    return found


def combined_measured_http(layout: Layout) -> int:
    return sum(m["transfer"]["http"]["response_content_length_bytes"]
               for number in APPROVED for m in completed_blocks(layout.run_dir(number)).values())


def block_hard_bytes(plan: Mapping[str, Any], block_id: str) -> int:
    """The extractor's own per-block hard accounting (exact projection x hard ratio + footer allowance)."""
    block = next(b for b in plan["blocks"] if b["block_id"] == block_id)
    exact = block["exact_projected_compressed_bytes"]
    return math.ceil(exact * plan["limits"]["per_block_http_hard_ratio"]) + block["estimates"]["http_transfer_bytes_low"] - exact


# ---------------------------------------------------------------------------
# First-week reconciliation and service decision
# ---------------------------------------------------------------------------


def gate_b_row(root: Path, number: int, approved: Mapping[int, Mapping[str, Any]] = APPROVED) -> dict[str, Any]:
    spec = approved[number]
    path = root / spec["gate_b_screening"]
    marker = json.loads((path.parent / "COMPLETE.json").read_text())
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != marker["files"]["screening.json"]["sha256"] or not digest.startswith(spec["gate_b_screening_sha256"]):
        raise GateCStop("gate_b_identity", f"Gate B screening for round {number} differs from its recorded hash")
    screening = json.loads(path.read_text())
    return next(r for r in screening["ranking"] if r["chute_id"] == spec["chute_id"])


def reconcile_first_week(root: Path, number: int, layout: Layout | None = None,
                         approved: Mapping[int, Mapping[str, Any]] = APPROVED) -> dict[str, Any]:
    """Exact comparison of the validated b1 source with the Gate B aggregates (counts, days, accounts)."""
    import duckdb

    layout = layout or Layout(root)
    manifest = completed_blocks(layout.run_dir(number)).get("b1")
    if manifest is None:
        raise GateCStop("reconciliation", f"round {number} b1 is not complete")
    row = gate_b_row(root, number, approved)
    artifact = layout.run_dir(number) / bx.BLOCKS_DIRECTORY / "b1" / bx.SOURCE_FILE
    connection = duckdb.connect()
    connection.execute("SET memory_limit='2GB'; SET threads=1")
    source = f"read_parquet('{artifact}')"
    total, valid, accounts = connection.execute(
        f"SELECT count(*), count(*) FILTER (WHERE user_id IS NOT NULL AND trim(user_id) <> ''), "
        f"count(DISTINCT user_id) FILTER (WHERE user_id IS NOT NULL AND trim(user_id) <> '') FROM {source}").fetchone()
    daily = [int(r[1]) for r in connection.execute(f"SELECT date_trunc('day', started_at) d, count(*) FROM {source} GROUP BY d ORDER BY d").fetchall()]
    daily_accounts = [int(r[1]) for r in connection.execute(
        f"SELECT date_trunc('day', started_at) d, count(DISTINCT user_id) FILTER (WHERE user_id IS NOT NULL AND trim(user_id) <> '') FROM {source} GROUP BY d ORDER BY d").fetchall()]
    connection.close()
    comparisons = {
        "request_count": (int(total), row["observed_invocation_rows"]),
        "valid_account_requests": (int(valid), row["valid_account_invocation_rows"]),
        "distinct_valid_accounts": (int(accounts), row["distinct_valid_accounts"]),
        "daily_requests": (daily, list(row["daily_observed_invocation_rows"])),
        "daily_distinct_valid_accounts": (daily_accounts, list(row["daily_distinct_valid_accounts"])),
        "manifest_request_count": (manifest["validation"]["summary"]["request_count"], row["observed_invocation_rows"]),
    }
    record = {
        "rehash_round": number, "chute_id": approved[number]["chute_id"], "at": _utc(),
        "comparisons": {k: {"source_b1": a, "gate_b": b, "equal": a == b} for k, (a, b) in comparisons.items()},
        "source_sha256": manifest.get("artifact", {}).get("sha256"),
    }
    record["passed"] = all(v["equal"] for v in record["comparisons"].values())
    _write_json(layout.reconciliation(number), record)
    layout.event(event="first_week_reconciliation", round=number, passed=record["passed"])
    return record


def record_service_decision(layout: Layout, *, consistent: bool, diagnostic_path: str, diagnostic_sha256: str, rationale: str) -> dict[str, Any]:
    record = {"round": 4, "consistent_with_text_generation": bool(consistent), "diagnostic": diagnostic_path,
              "diagnostic_sha256": diagnostic_sha256, "rationale": rationale, "at": _utc()}
    _write_json(layout.service_decision, record)
    layout.event(event="service_characterization_decision", consistent=bool(consistent))
    return record


# ---------------------------------------------------------------------------
# Machine gate and sequencing
# ---------------------------------------------------------------------------


def machine_gate(layout: Layout, required_free_disk: int, *, reader: Callable[[], tuple[dict, list]] | None = None,
                 sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    gate = machine_state.MachineGate(
        min_available_bytes=MACHINE["min_available_bytes"], min_free_disk_bytes=required_free_disk,
        disk_path=str(layout.root), duplicate_patterns=MACHINE["duplicate_process_patterns"],
        max_background_received_bytes_per_second=MACHINE["max_background_received_bytes_per_second"],
        require_ac_power=MACHINE["require_ac_power"])
    reader = reader or (lambda: machine_state.check(gate))
    waited = 0.0
    while True:
        state, failures = reader()
        layout.event(event="machine_gate", state=state, failures=failures)
        if not failures:
            return state
        if waited >= MACHINE["max_wait_seconds"]:
            raise GateCStop("machine_gate", f"machine conditions not met after {waited:.0f} s: {failures}")
        sleep(MACHINE["wait_seconds"])
        waited += MACHINE["wait_seconds"]


def next_block(layout: Layout) -> tuple[int, str] | None:
    done = {number: set(completed_blocks(layout.run_dir(number))) for number in APPROVED}
    for number, block in SEQUENCE:
        if block not in done[number]:
            return number, block
    return None


def prerequisites(layout: Layout, number: int, block: str) -> None:
    """Order, attempt, reconciliation and round-4 service prerequisites for one block."""
    for other in APPROVED:
        problems = unresolved_attempts(layout.run_dir(other))
        if problems:
            raise GateCStop("unresolved_attempt", f"earlier failed or incomplete attempt requires review: {problems}")
    if next_block(layout) != (number, block):
        raise GateCStop("order", f"block round {number} {block} is not next in the approved order (next: {next_block(layout)})")
    if block == "b2":
        path = layout.reconciliation(number)
        if not path.exists() or not json.loads(path.read_text()).get("passed"):
            raise GateCStop("reconciliation", f"round {number} first-week reconciliation has not passed")
        if number == 4:
            path = layout.service_decision
            if not path.exists():
                raise GateCStop("service_characterization", "round-4 b1 service characterization has not been reviewed and recorded")
            if not json.loads(path.read_text()).get("consistent_with_text_generation"):
                raise GateCStop("service_characterization", "round-4 diagnostics contradict the text-generation interpretation")


@dataclass
class Runner:
    """Injectable execution (tests replace ``extract`` and ``gate_reader``)."""

    root: Path = REPOSITORY
    remote: bool = True
    extract: Callable[..., dict[str, Any]] = field(default=bx.run_blockwise_extraction)
    gate_reader: Callable[[], tuple[dict, list]] | None = None
    sleep: Callable[[float], None] = time.sleep
    config_overrides: Mapping[str, Any] = field(default_factory=dict)
    source_override: Mapping[int, Mapping[int, str]] | None = None
    approved: Mapping[int, Mapping[str, Any]] = field(default_factory=lambda: APPROVED)
    combined_cap: int = COMBINED_HTTP_CAP

    def run_one(self, layout: Layout, number: int, block: str) -> dict[str, Any]:
        plan, sha = verify_candidate_plan(number, self.root, self.approved)
        prerequisites(layout, number, block)
        measured = combined_measured_http(layout)
        hard = block_hard_bytes(plan, block)
        if measured + hard > self.combined_cap:
            raise GateCStop("combined_budget", f"measured {measured} + block hard {hard} > combined cap {self.combined_cap}")
        spec = next(b for b in plan["blocks"] if b["block_id"] == block)
        required_disk = spec["estimates"]["local_source_bytes_high"] + plan["limits"]["duckdb_temp_hard_bytes"] + plan["limits"]["free_disk_margin_bytes"]
        state = machine_gate(layout, required_disk, reader=self.gate_reader, sleep=self.sleep)
        layout.event(event="block_launch", round=number, block=block, plan_sha256=sha, combined_measured_before=measured,
                     block_hard_bytes=hard, remaining_combined_budget=self.combined_cap - measured, machine=state)
        locations = (self.source_override or {}).get(number) or source_locations(plan)
        config = bx.ExtractionConfig(plan_path=self.root / self.approved[number]["plan_path"],
                                     expected_plan_sha256=self.approved[number]["plan_sha256"],
                                     source_locations=locations, remote=self.remote,
                                     expected_reconciliation=self.approved[number]["expected_reconciliation"],
                                     **dict(self.config_overrides))
        result = self.extract(config, layout.run_dir(number), approved_blocks=[block])
        after = combined_measured_http(layout)
        layout.event(event="block_finished", round=number, block=block, state=result["state"], combined_measured_after=after)
        if result["state"] not in ("approved_blocks_completed", "dataset_complete"):
            raise GateCStop("extractor_stop", f"round {number} {block}: extractor state {result['state']}")
        if block not in completed_blocks(layout.run_dir(number)):
            raise GateCStop("extractor_stop", f"round {number} {block} has no completion marker")
        if after > self.combined_cap:
            raise GateCStop("combined_budget", f"combined measured HTTP {after} exceeds the cap {self.combined_cap}")
        return result

    def run(self, *, max_blocks: int = len(SEQUENCE)) -> dict[str, Any]:
        layout = Layout(self.root)
        layout.event(event="driver_started", combined_cap=self.combined_cap)
        executed = []
        try:
            for _ in range(max_blocks):
                target = next_block(layout)
                if target is None:
                    break
                number, block = target
                self.run_one(layout, number, block)
                executed.append(f"round_{number}/{block}")
                if block == "b1":
                    record = reconcile_first_week(self.root, number, layout, self.approved)
                    if not record["passed"]:
                        raise GateCStop("reconciliation", f"round {number} first-week reconciliation failed")
                    if number == 4:
                        raise GateCStop("awaiting_service_characterization",
                                        "round-4 b1 complete and reconciled; review the service characterization before b2")
            state = {"state": "complete" if next_block(layout) is None else "paused", "executed": executed}
        except GateCStop as stop:
            state = {"state": "stopped", "kind": stop.kind, "reason": str(stop), "executed": executed}
        state["combined_measured_http"] = combined_measured_http(layout)
        state["next_block"] = next_block(layout)
        _write_json(layout.base / "driver_status.json", state | {"at": _utc()})
        layout.event(event="driver_finished", **state)
        return state


def full_window_accounts(root: Path, number: int, approved: Mapping[int, Mapping[str, Any]] = APPROVED) -> dict[str, Any]:
    """Exact distinct valid accounts over both block files (one COUNT DISTINCT, never a sum of blocks)."""
    import duckdb

    run_dir = Layout(root).run_dir(number)
    blocks = completed_blocks(run_dir)
    if set(blocks) != {"b1", "b2"}:
        raise GateCStop("coverage", f"round {number}: both blocks are required")
    files = [str(run_dir / bx.BLOCKS_DIRECTORY / b / bx.SOURCE_FILE) for b in ("b1", "b2")]
    connection = duckdb.connect()
    connection.execute("SET memory_limit='2GB'; SET threads=1")
    rows, accounts, ids, lo, hi = connection.execute(
        f"SELECT count(*), count(DISTINCT user_id) FILTER (WHERE user_id IS NOT NULL AND trim(user_id) <> ''), "
        f"count(DISTINCT invocation_id), min(started_at), max(started_at) FROM read_parquet({files!r})").fetchone()
    connection.close()
    spans = [(blocks[b]["block"]["start_inclusive"], blocks[b]["block"]["end_exclusive"]) for b in ("b1", "b2")]
    window = approved[number]["window"]
    contiguous = spans[0][0] == window[0] and spans[0][1] == spans[1][0] and spans[1][1] == window[1]
    return {"round": number, "requests": int(rows), "distinct_invocation_ids": int(ids), "distinct_valid_accounts": int(accounts),
            "min_started_at": str(lo), "max_started_at": str(hi), "block_intervals": spans,
            "complete_nonoverlapping_coverage": bool(contiguous and rows == ids),
            "sum_of_block_requests": sum(blocks[b]["validation"]["summary"]["request_count"] for b in ("b1", "b2"))}
