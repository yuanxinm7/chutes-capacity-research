"""Step 6 Gate D: provenance checks and B2 filtering configuration for the Gate C candidates.

Local only.  Reuses the unchanged, validated B2 filtering implementation
(:mod:`src.round2_filtering`) on the two Gate C candidate datasets:

* R3 — DeepSeek-V3-0324, chute ``154ad01c-…``, round 3, [1970-06-21, 1970-07-05), seed 5301;
* R4 — DeepSeek-V3-0324-TEE, chute ``0df3133d-…``, round 4, [1970-09-20, 1970-10-04), seed 5401.

Accounts are never matched, merged or linked across rounds.  The B2 run-identity
"kind" label still says ``round2`` because the module is reused unchanged; the
``rehash_round`` and ``chute_id`` fields of every identity identify the candidate.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

from src import blockwise_extraction as bx
from src import gate_c_acquisition as gca
from src import machine_state
from src.round2_filtering import B2Block, B2Config

REPOSITORY = Path(__file__).resolve().parents[1]
GATE_D_ROOT = "outputs/step_6_gate_d"


@dataclass(frozen=True)
class Candidate:
    number: int
    label: str
    model_name: str
    chute_id: str
    window: tuple[str, str]
    seed: int
    expected_requests: int
    expected_accounts: int
    block_sha256: Mapping[str, str]
    block_rows: Mapping[str, int]
    dataset_complete_sha256_prefix: str


CANDIDATES: dict[int, Candidate] = {
    3: Candidate(3, "r3", "DeepSeek-V3-0324", "154ad01c-a431-5744-83c8-651215124360", ("1970-06-21 00:00:00", "1970-07-05 00:00:00"), 5301,
                 26_297_193, 15_808,
                 {"b1": "20b3dab358468a7ba364e67e787c548cdd063ef91238c6aaa204652d74e31422",
                  "b2": "c1bea5c15515cc5e7ac9ebd101836d3131834235469f22f5fc052d30415d7ae7"},
                 {"b1": 13_392_992, "b2": 12_904_201}, "96e5c109"),
    4: Candidate(4, "r4", "DeepSeek-V3-0324-TEE", "0df3133d-c477-56d2-b4db-f2093bb150a1", ("1970-09-20 00:00:00", "1970-10-04 00:00:00"), 5401,
                 13_979_858, 14_939,
                 {"b1": "111e0af912f73854ffd12a8c6a4244474504e6097f4ccdc8fb9c5ab387230124",
                  "b2": "e72feabcc6e00bdaf5bbf22d7b153e4e56041741d102a8e5ae83f238cae17695"},
                 {"b1": 6_888_313, "b2": 7_091_545}, "c4d45374"),
}
WINDOW_MINUTES = 20_160
# Files whose bytes are request-level round-1/round-2 sources: preservation is checked by size only
# (the Gate D authorization forbids rereading them).
REQUEST_LEVEL_SOURCE_MARKERS = ("request_level_source.parquet", "step_5_round2_extract/round2_42day_20261206/blocks/")


class GateDStop(RuntimeError):
    pass


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 2**20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def gate_d_root(root: Path = REPOSITORY) -> Path:
    return root / GATE_D_ROOT


def filtering_run_dir(number: int, root: Path = REPOSITORY) -> Path:
    return gate_d_root(root) / "filtering" / f"round_{number}"


def source_path(number: int, block: str, root: Path = REPOSITORY) -> Path:
    return gca.Layout(root).run_dir(number) / bx.BLOCKS_DIRECTORY / block / bx.SOURCE_FILE


# ---------------------------------------------------------------------------
# Provenance
# ---------------------------------------------------------------------------


def _require(checks: dict[str, Any], name: str, ok: bool, detail: Any = None) -> None:
    checks[name] = {"ok": bool(ok), **({"detail": detail} if detail is not None else {})}


def verify_provenance(number: int, root: Path = REPOSITORY, *, candidates: Mapping[int, Candidate] = CANDIDATES,
                      approved: Mapping[int, Mapping[str, Any]] = gca.APPROVED, count_accounts: bool = True) -> dict[str, Any]:
    """Exact pre-processing checks of one Gate C candidate dataset.  Raises :class:`GateDStop` on any failure."""
    import pyarrow.parquet as pq

    cand = candidates[number]
    spec = approved[number]
    layout = gca.Layout(root)
    run_dir = layout.run_dir(number)
    checks: dict[str, Any] = {}
    plan, plan_sha = gca.verify_candidate_plan(number, root, approved)
    _require(checks, "plan_identity", plan_sha == spec["plan_sha256"] and plan["chute_id"] == cand.chute_id and plan["rehash_round"] == number,
             plan_sha)
    complete_path = run_dir / "DATASET_COMPLETE.json"
    complete_sha = sha256_file(complete_path)
    complete = json.loads(complete_path.read_text())
    _require(checks, "dataset_complete_record", complete_sha.startswith(cand.dataset_complete_sha256_prefix), complete_sha)
    _require(checks, "dataset_complete_plan", complete["plan_sha256"] == spec["plan_sha256"])
    _require(checks, "dataset_complete_window", list(complete["window"]) == list(cand.window), complete["window"])
    _require(checks, "dataset_complete_requests", complete["totals"]["request_count"] == cand.expected_requests, complete["totals"]["request_count"])
    _require(checks, "dataset_complete_invalid_accounts", complete["totals"]["invalid_account_rows"] == 0)
    _require(checks, "dataset_complete_coverage", complete["coverage"]["fully_covered_days"] == 14 and not complete["coverage"]["zero_request_full_days"],
             complete["coverage"])
    blocks: dict[str, Any] = {}
    manifests = gca.completed_blocks(run_dir)
    _require(checks, "block_set", sorted(manifests) == ["b1", "b2"] and [b["block_id"] for b in complete["blocks"]] == ["b1", "b2"], sorted(manifests))
    for entry in complete["blocks"]:
        block = entry["block_id"]
        manifest = manifests[block]
        path = source_path(number, block, root)
        digest = sha256_file(path)
        schema = pq.read_schema(path)
        summary = manifest["validation"]["summary"]
        blocks[block] = {"sha256": digest, "rows": entry["rows"], "start": manifest["block"]["start_inclusive"], "end": manifest["block"]["end_exclusive"],
                         "it_valid_sum": summary["it_valid_sum"], "ot_valid_sum": summary["ot_valid_sum"], "size_bytes": path.stat().st_size}
        _require(checks, f"{block}_checksum", digest == cand.block_sha256[block] == entry["source_sha256"] == manifest["artifact"]["sha256"], digest)
        _require(checks, f"{block}_rows", entry["rows"] == cand.block_rows[block] == manifest["artifact"]["num_rows"] == summary["request_count"]
                 == pq.ParquetFile(path).metadata.num_rows, entry["rows"])
        _require(checks, f"{block}_schema_12_fields", tuple(schema.names) == bx.SOURCE_COLUMNS, schema.names)
        _require(checks, f"{block}_scope", manifest["chute_id"] == cand.chute_id and manifest["rehash_round"] == number
                 and summary["wrong_chute_rows"] == 0 and summary["wrong_round_rows"] == 0 and summary["outside_block_rows"] == 0,
                 {k: summary[k] for k in ("wrong_chute_rows", "wrong_round_rows", "outside_block_rows")})
        _require(checks, f"{block}_run_identity", manifest["run_identity_sha256"] == complete["run_identity_sha256"])
    spans = [(blocks[b]["start"], blocks[b]["end"]) for b in ("b1", "b2")]
    _require(checks, "contiguous_nonoverlapping_blocks", spans[0][0] == cand.window[0] and spans[0][1] == spans[1][0] and spans[1][1] == cand.window[1], spans)
    _require(checks, "block_rows_sum", sum(b["rows"] for b in blocks.values()) == cand.expected_requests)
    reconciliation_path = layout.reconciliation(number)
    reconciliation = json.loads(reconciliation_path.read_text())
    _require(checks, "first_week_gate_b_reconciliation", reconciliation["passed"] and reconciliation["source_sha256"] == cand.block_sha256["b1"]
             and reconciliation["chute_id"] == cand.chute_id and reconciliation["rehash_round"] == number)
    if number == 4:
        decision = json.loads(layout.service_decision.read_text())
        _require(checks, "round4_service_characterization_decision", decision["consistent_with_text_generation"] is True)
    full = None
    if count_accounts:
        full = gca.full_window_accounts(root, number, approved)
        _require(checks, "full_window_requests", full["requests"] == cand.expected_requests == full["sum_of_block_requests"], full["requests"])
        _require(checks, "full_window_accounts", full["distinct_valid_accounts"] == cand.expected_accounts, full["distinct_valid_accounts"])
        _require(checks, "full_window_complete_nonoverlapping", full["complete_nonoverlapping_coverage"])
    failing = [k for k, v in checks.items() if not v["ok"]]
    record = {"round": number, "label": cand.label, "chute_id": cand.chute_id, "plan_sha256": plan_sha,
              "dataset_complete_sha256": complete_sha, "run_identity_sha256": complete["run_identity_sha256"],
              "blocks": blocks, "full_window": full, "checks": checks, "failing": failing, "passed": not failing}
    if failing:
        raise GateDStop(f"round {number}: provenance checks failed: {failing}")
    return record


def verify_preservation(snapshot_path: Path, root: Path = REPOSITORY) -> dict[str, Any]:
    """Compare every snapshot file with the current file (sha256 and size; size only for request-level sources)."""
    snapshot = json.loads(snapshot_path.read_text())
    changed, missing, size_only = [], [], 0
    for relative, (size, digest) in sorted(snapshot.items()):
        path = root / relative
        if not path.is_file():
            missing.append(relative)
            continue
        if path.stat().st_size != size:
            changed.append(relative)
            continue
        if any(marker in relative for marker in REQUEST_LEVEL_SOURCE_MARKERS):
            size_only += 1
            continue
        if sha256_file(path) != digest:
            changed.append(relative)
    return {"snapshot": str(snapshot_path.relative_to(root)) if snapshot_path.is_relative_to(root) else str(snapshot_path),
            "files": len(snapshot), "hashed": len(snapshot) - size_only - len(missing), "size_only_request_level_sources": size_only,
            "changed": changed, "missing": missing, "unchanged": not changed and not missing}


# ---------------------------------------------------------------------------
# B2 configuration (unchanged filtering implementation)
# ---------------------------------------------------------------------------


def build_b2_config(number: int, root: Path = REPOSITORY, *, with_gate: bool, candidates: Mapping[int, Candidate] = CANDIDATES,
                    approved: Mapping[int, Mapping[str, Any]] = gca.APPROVED) -> B2Config:
    cand = candidates[number]
    run_dir = gca.Layout(root).run_dir(number)
    complete = json.loads((run_dir / "DATASET_COMPLETE.json").read_text())
    if complete["plan_sha256"] != approved[number]["plan_sha256"] or complete["totals"]["request_count"] != cand.expected_requests:
        raise GateDStop(f"round {number}: acquisition completion record does not match the approved dataset")
    blocks = []
    for entry in complete["blocks"]:
        manifest = json.loads((run_dir / bx.BLOCKS_DIRECTORY / entry["block_id"] / bx.MANIFEST_FILE).read_text())
        if manifest["artifact"]["sha256"] != entry["source_sha256"] or entry["source_sha256"] != cand.block_sha256[entry["block_id"]]:
            raise GateDStop(f"round {number} {entry['block_id']}: manifest, completion record and approved checksum disagree")
        summary = manifest["validation"]["summary"]
        blocks.append(B2Block(
            block_id=entry["block_id"],
            start=datetime.fromisoformat(manifest["block"]["start_inclusive"]),
            end=datetime.fromisoformat(manifest["block"]["end_exclusive"]),
            source_path=source_path(number, entry["block_id"], root),
            source_sha256=entry["source_sha256"],
            source_rows=entry["rows"],
            source_it_valid_sum=summary["it_valid_sum"],
            source_ot_valid_sum=summary["ot_valid_sum"],
        ))
    gate = None
    if with_gate:
        disk_path = str(gate_d_root(root))

        def gate(block: B2Block):
            outputs_high = int(block.source_rows * 40)
            return machine_state.check(machine_state.MachineGate(
                min_available_bytes=int(2.5 * 2**30),
                min_free_disk_bytes=outputs_high + 30_000_000_000 + 10_000_000_000,
                disk_path=disk_path,
                duplicate_patterns=("run_gate_d.py filter", "run_step_5_b2_filtering.py run", "run_gate_c_acquisition.py run",
                                    "run_step_5_blockwise_extraction.py run"),
                exclude_pid=os.getpid(),
            ))
    return B2Config(
        chute_id=cand.chute_id,
        rehash_round=number,
        blocks=blocks,
        acquisition_plan_sha256=approved[number]["plan_sha256"],
        acquisition_run_identity_sha256=complete["run_identity_sha256"],
        machine_gate=gate,
        pressure_reader=machine_state.pressure_level if with_gate else None,
    )
