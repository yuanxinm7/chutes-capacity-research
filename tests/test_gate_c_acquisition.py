"""Synthetic tests for the Step 6 Gate C acquisition launcher (local Parquet only; no network)."""

from __future__ import annotations

import copy
import hashlib
import json
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import blockwise_extraction as bx
from src import gate_c_acquisition as gca
from tests.test_blockwise_extraction import ESTIMATION, SCHEMA, _local_reader
from src.dataset_catalog import map_shard_row_groups

WINDOWS = {3: datetime(1970, 6, 21), 4: datetime(1970, 9, 20)}
CHUTES = {3: "chute-r3", 4: "chute-r4"}
SHARDS = {3: (21, 22), 4: (34, 35)}


def _rows(number: int) -> list[dict]:
    start = WINDOWS[number]
    t, n, rows = start - timedelta(hours=12), 0, []
    users = ["a", "b", "c", "", None, "d", "e"]
    it_values = [100.0, None, 140_000.0, float("nan"), -2.0, 1.5, 0.0, 33.0]
    while t < start + timedelta(days=14, hours=12):
        rows.append({"invocation_id": number * 10**6 + n, "function_name": "chat" if n % 4 else "completion",
                     "chute_id": CHUTES[number] if n % 3 else "other", "user_id": users[n % len(users)],
                     "rehash_round": number, "instance_id": f"i{n % 3}", "started_at": t,
                     "completed_at": None if n % 13 == 0 else t + timedelta(seconds=2),
                     "it": it_values[n % len(it_values)], "ot": None if n % 5 == 0 else float(n % 17),
                     "ct": None, "ttft": None if n % 11 == 0 else 0.3})
        t += timedelta(minutes=45)
        n += 1
    return rows


def _plan(directory: Path, number: int) -> tuple[dict, dict[int, Path]]:
    rows = _rows(number)
    half = len(rows) // 2
    paths, shard_files, row_groups = {}, [], []
    for shard, part in zip(SHARDS[number], (rows[:half], rows[half:])):
        path = directory / f"r{number}-{shard}.parquet"
        pq.write_table(pa.Table.from_pylist(part, schema=SCHEMA), path, row_group_size=29, compression="zstd")
        paths[shard] = path
        mapping = map_shard_row_groups(str(path), path.stat().st_size, metadata_reader=_local_reader(path))
        row_groups += bx.row_group_records_from_footer(shard, [
            {"index": rg.index, "num_rows": rg.num_rows, "started_at_min": rg.started_at_min, "started_at_max": rg.started_at_max,
             "rehash_round_min": rg.rehash_round_min, "rehash_round_max": rg.rehash_round_max,
             "compressed_column_sizes": rg.compressed_column_sizes} for rg in mapping.row_groups])
        meta = pq.read_metadata(path)
        shard_files.append({"shard": shard, "path": path.name, "file_size": path.stat().st_size, "num_rows": meta.num_rows, "num_row_groups": meta.num_row_groups})
    limits = dict(gca.APPROVED_LIMITS) | {"cumulative_http_hard_bytes": 10**12, "duckdb_memory_limit": "2GB"}
    plan = bx.build_acquisition_plan(
        plan_id=f"synthetic-{number}", dataset_repository="harvardMadsys/chutes_metadata",
        dataset_revision="85722e694bf7bb8a5a5ccdf70424fa5998372467", chute_id=CHUTES[number], model_name=f"model-{number}",
        rehash_round=number, window_start=WINDOWS[number], window_end=WINDOWS[number] + timedelta(days=14),
        block_length=timedelta(days=7), shard_files=shard_files, row_groups=row_groups, estimation=ESTIMATION, limits=limits)
    return plan, paths


def _gate_b(directory: Path, number: int, *, perturb: int = 0) -> tuple[str, str]:
    start = WINDOWS[number]
    selected = [r for r in _rows(number) if r["chute_id"] == CHUTES[number] and start <= r["started_at"] < start + timedelta(days=7)]
    valid = [r for r in selected if r["user_id"] is not None and r["user_id"].strip()]
    days = [start + timedelta(days=i) for i in range(7)]
    row = {"chute_id": CHUTES[number], "observed_invocation_rows": len(selected) + perturb,
           "valid_account_invocation_rows": len(valid), "distinct_valid_accounts": len({r["user_id"] for r in valid}),
           "daily_observed_invocation_rows": [sum(1 for r in selected if d <= r["started_at"] < d + timedelta(days=1)) for d in days],
           "daily_distinct_valid_accounts": [len({r["user_id"] for r in valid if d <= r["started_at"] < d + timedelta(days=1)}) for d in days]}
    target = directory / f"gate_b_round_{number}"
    target.mkdir(parents=True, exist_ok=True)
    data = json.dumps({"ranking": [row]}).encode()
    (target / "screening.json").write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    (target / "COMPLETE.json").write_text(json.dumps({"files": {"screening.json": {"sha256": digest}}}))
    return str((target / "screening.json").relative_to(directory)), digest


class Env:
    def __init__(self, root: Path, *, perturb_round: int | None = None):
        self.root = root
        self.approved, self.sources = {}, {}
        for number in (3, 4):
            plan, paths = _plan(root, number)
            data = bx.canonical_json_bytes(plan)
            (root / f"plan_{number}.json").write_bytes(data)
            screening, digest = _gate_b(root, number, perturb=1 if perturb_round == number else 0)
            self.approved[number] = {
                "plan_path": f"plan_{number}.json", "plan_sha256": hashlib.sha256(data).hexdigest(),
                "chute_id": CHUTES[number], "model_name": f"model-{number}", "rehash_round": number,
                "window": (plan["window_start_inclusive"], plan["window_end_exclusive"]),
                "blocks": {b["block_id"]: (b["start_inclusive"], b["end_exclusive"]) for b in plan["blocks"]},
                "expected_reconciliation": {k: plan["reconciliation"][k] for k in ("unique_overlapping_row_groups", "single_pass_projected_compressed_bytes")},
                "cumulative_http_hard_bytes": 10**12, "gate_b_screening": screening, "gate_b_screening_sha256": digest[:8]}
            self.sources[number] = {s: str(p) for s, p in paths.items()}
        self.gate_calls = 0

    def gate(self):
        self.gate_calls += 1
        return {"ac_power": True}, []

    def runner(self, **overrides) -> gca.Runner:
        arguments = dict(root=self.root, remote=False, gate_reader=self.gate, sleep=lambda s: None, source_override=self.sources,
                         approved=self.approved, config_overrides=dict(install_signal_handlers=False, crash_diagnostics=False,
                                                                       sample_interval_seconds=0.05, received_bytes_reader=None,
                                                                       free_disk_reader=lambda path: 10**13))
        arguments.update(overrides)
        return gca.Runner(**arguments)

    @property
    def layout(self) -> gca.Layout:
        return gca.Layout(self.root)


def test_real_locked_plans_match_the_approved_specification():
    for number in (3, 4):
        plan, sha = gca.verify_candidate_plan(number)
        assert sha == gca.APPROVED[number]["plan_sha256"]
        assert plan["chute_id"] == gca.APPROVED[number]["chute_id"]
    assert gca.SEQUENCE == ((3, "b1"), (3, "b2"), (4, "b1"), (4, "b2"))


@pytest.mark.parametrize("field,value", [("chute_id", "154ad01c"), ("rehash_round", 4), ("plan_sha256", "0" * 64),
                                          ("window", ("1970-06-21 00:00:00", "1970-07-06 00:00:00")),
                                          ("cumulative_http_hard_bytes", 1)])
def test_plan_identity_mismatch_is_refused(field, value):
    approved = copy.deepcopy(gca.APPROVED)
    approved[3][field] = value
    with pytest.raises(gca.GateCStop) as stop:
        gca.verify_candidate_plan(3, approved=approved)
    assert stop.value.kind == "plan_identity"


def test_unapproved_candidate_is_refused():
    with pytest.raises(gca.GateCStop) as stop:
        gca.verify_candidate_plan(2)
    assert stop.value.kind == "unapproved_candidate"


def test_plan_with_different_schema_or_limits_is_refused(tmp_path):
    env = Env(tmp_path)
    plan = json.loads((tmp_path / "plan_3.json").read_text())
    plan["limits"]["rss_hard_bytes"] = 8 * 2**30
    data = bx.canonical_json_bytes(plan)
    (tmp_path / "plan_3.json").write_bytes(data)
    env.approved[3]["plan_sha256"] = hashlib.sha256(data).hexdigest()
    with pytest.raises(gca.GateCStop, match="limit:rss_hard_bytes"):
        gca.verify_candidate_plan(3, tmp_path, env.approved)


def test_full_sequence_with_reconciliation_and_service_gate(tmp_path):
    env = Env(tmp_path)
    first = env.runner().run()
    assert first["state"] == "stopped" and first["kind"] == "awaiting_service_characterization"
    assert first["executed"] == ["round_3/b1", "round_3/b2", "round_4/b1"]
    assert first["next_block"] == (4, "b2")
    for number in (3, 4):
        record = json.loads(env.layout.reconciliation(number).read_text())
        assert record["passed"] and all(v["equal"] for v in record["comparisons"].values())
    # Without a decision the next run refuses b2 and extracts nothing.
    again = env.runner().run()
    assert again["kind"] == "service_characterization" and again["executed"] == []
    gca.record_service_decision(env.layout, consistent=True, diagnostic_path="d.json", diagnostic_sha256="x", rationale="synthetic")
    final = env.runner().run()
    assert final["state"] == "complete" and final["executed"] == ["round_4/b2"]
    for number in (3, 4):
        window = gca.full_window_accounts(tmp_path, number, env.approved)
        start = WINDOWS[number]
        expected = [r for r in _rows(number) if r["chute_id"] == CHUTES[number] and start <= r["started_at"] < start + timedelta(days=14)]
        assert window["requests"] == len(expected) == window["sum_of_block_requests"]
        assert window["distinct_valid_accounts"] == len({r["user_id"] for r in expected if r["user_id"] and r["user_id"].strip()})
        assert window["complete_nonoverlapping_coverage"]
    events = [json.loads(line)["event"] for line in env.layout.events.read_text().splitlines()]
    assert events.count("block_launch") == 4 and events.count("machine_gate") == 4


def test_completed_blocks_are_reused_not_reextracted(tmp_path):
    env = Env(tmp_path)
    env.runner().run(max_blocks=1)
    source = env.layout.run_dir(3) / "blocks" / "b1" / "source.parquet"
    digest = bx.sha256_file(source)
    calls = []

    def extract(config, run_dir, *, approved_blocks):
        calls.append(list(approved_blocks))
        return bx.run_blockwise_extraction(config, run_dir, approved_blocks=approved_blocks)

    env.runner(extract=extract).run(max_blocks=1)
    assert calls == [["b2"]]
    assert bx.sha256_file(source) == digest


def test_first_week_mismatch_stops_before_second_week(tmp_path):
    env = Env(tmp_path, perturb_round=3)
    result = env.runner().run()
    assert result["kind"] == "reconciliation" and result["executed"] == ["round_3/b1"]
    assert not (env.layout.run_dir(3) / "blocks" / "b2").exists()
    with pytest.raises(gca.GateCStop):
        gca.prerequisites(env.layout, 3, "b2")


def test_contradicting_service_decision_blocks_round4_second_week(tmp_path):
    env = Env(tmp_path)
    env.runner().run()
    gca.record_service_decision(env.layout, consistent=False, diagnostic_path="d.json", diagnostic_sha256="x", rationale="synthetic")
    result = env.runner().run()
    assert result["kind"] == "service_characterization" and result["executed"] == []


def test_combined_cap_is_enforced_before_launch(tmp_path):
    env = Env(tmp_path)
    result = env.runner(combined_cap=1).run()
    assert result["kind"] == "combined_budget" and result["executed"] == []
    assert not env.layout.run_dir(3).exists()


def test_machine_gate_failure_stops_without_extraction(tmp_path):
    env = Env(tmp_path)
    result = env.runner(gate_reader=lambda: ({"ac_power": False}, ["not on AC power"])).run()
    assert result["kind"] == "machine_gate" and result["executed"] == []
    assert not env.layout.run_dir(3).exists()


def test_unresolved_attempt_requires_review(tmp_path):
    env = Env(tmp_path)
    env.runner().run(max_blocks=1)
    (env.layout.run_dir(3) / "quarantine").mkdir(exist_ok=True)
    (env.layout.run_dir(3) / "quarantine" / "x").write_text("failed attempt")
    result = env.runner().run()
    assert result["kind"] == "unresolved_attempt" and result["executed"] == []


def test_out_of_order_block_is_refused(tmp_path):
    env = Env(tmp_path)
    with pytest.raises(gca.GateCStop) as stop:
        env.runner().run_one(env.layout, 4, "b1")
    assert stop.value.kind == "order"
