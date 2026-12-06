"""Synthetic, hand-checkable tests for Step 5 B2 filtering (no real trace data)."""

from __future__ import annotations

from datetime import datetime, timedelta
import json
import math
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import machine_state
from src.checkpointed_rotation import sha256_file
from src.round2_filtering import (
    OFFERED_SCHEMA,
    SCENARIO_SCHEMA,
    B2Block,
    B2Config,
    B2Error,
    B2ValidationError,
    busiest_count,
    busiest_minutes,
    order_statistic,
    read_status,
    run_b2,
    window_summary,
)

CHUTE = "chute-x"
INF = float("inf")
NAN = float("nan")
T0 = datetime(1970, 3, 21)

SCHEMA = pa.schema([
    ("invocation_id", pa.int64()), ("function_name", pa.string()), ("chute_id", pa.string()), ("user_id", pa.string()),
    ("rehash_round", pa.int32()), ("instance_id", pa.string()), ("started_at", pa.timestamp("us")), ("completed_at", pa.timestamp("us")),
    ("it", pa.float32()), ("ot", pa.float32()), ("ct", pa.float32()), ("ttft", pa.float32()),
])

# (user, minute offset from block start, it, ot, ct, ttft, completed?)
ROWS_DAY1 = [
    ("u2_a", 0, 100, 10, None, 1.0, True),        # included both
    ("u2_a", 0, 200, 20, None, None, True),       # included both (same account-minute), ttft missing
    ("u2_a", 0, None, None, None, None, False),   # jointly missing
    ("u2_b", 0, 140000, 5, None, 2.0, True),      # between caps: excluded at 131072, included at 163840
    ("u2_b", 1, 200000, 1, None, 3.0, True),      # above both caps
    ("u2_c", 1, None, 7, None, None, True),       # it-only missing
    ("u2_c", 1, 5, None, None, None, True),       # ot-only missing
    ("u2_c", 2, INF, 3, None, None, True),        # non-finite
    ("u2_d", 2, -1, 3, None, None, True),         # negative
    ("u2_d", 2, 1.5, 3, None, None, True),        # non-integer
    ("  ", 2, 50, 5, None, None, True),           # invalid (blank) account
    ("u2_e", 3, 131072, 2142826, 4.0, 1.0, True), # exactly at the cap is included; huge output kept; ct known
]
ROWS_DAY2 = [
    ("u2_a", 1440, 300, 30, None, 1.0, True),
    ("u2_f", 1441, 163840, 1, None, 1.0, True),   # at 163840 cap: excluded at 131072, included at 163840
]


def write_source(path: Path, rows, start: datetime = T0, chute: str = CHUTE, rehash: int = 2) -> None:
    columns: dict[str, list] = {f.name: [] for f in SCHEMA}
    for index, (user, minute, it, ot, ct, ttft, completed) in enumerate(rows):
        started = start + timedelta(minutes=minute, seconds=index % 50)
        columns["invocation_id"].append(1000 + index)
        columns["function_name"].append("chat_stream")
        columns["chute_id"].append(chute)
        columns["user_id"].append(user)
        columns["rehash_round"].append(rehash)
        columns["instance_id"].append("i1")
        columns["started_at"].append(started)
        columns["completed_at"].append(started + timedelta(seconds=2) if completed else None)
        columns["it"].append(it)
        columns["ot"].append(ot)
        columns["ct"].append(ct)
        columns["ttft"].append(ttft)
    pq.write_table(pa.table(columns, schema=SCHEMA), path)


def make_block(tmp_path: Path, block_id: str = "b1", rows=None, start: datetime = T0, days: int = 2) -> B2Block:
    path = tmp_path / f"{block_id}.parquet"
    write_source(path, rows if rows is not None else ROWS_DAY1 + ROWS_DAY2, start)
    count = pq.read_metadata(path).num_rows
    return B2Block(block_id, start, start + timedelta(days=days), path, sha256_file(path), count)


def config_for(blocks, **overrides) -> B2Config:
    return B2Config(chute_id=CHUTE, rehash_round=2, blocks=blocks, acquisition_plan_sha256="p" * 64,
                    acquisition_run_identity_sha256="r" * 64, sample_interval_seconds=0.05, **overrides)


def load(path: Path) -> list[dict]:
    return pq.read_table(path).to_pylist()


def test_order_statistic_and_busiest_conventions() -> None:
    assert math.ceil(60480 * 0.99) == 59876 and math.ceil(20160 * 0.99) == 19959 and math.ceil(10080 * 0.99) == 9980
    assert (busiest_count(60480), busiest_count(20160), busiest_count(10080)) == (605, 202, 101)
    values = list(range(1, 101))
    assert order_statistic(values, 0.99) == 99 and order_statistic(values, 0.5) == 50
    assert order_statistic([0.0] * 19_959 + [1.0] * 201, 0.99) == 0.0
    minutes = [T0 + timedelta(minutes=i) for i in range(4)]
    assert busiest_minutes(minutes, [5, 9, 9, 1], 2) == [minutes[1], minutes[2]]  # tie -> earlier minute first


def test_block_filtering_accounting_and_derivatives(tmp_path: Path) -> None:
    block = make_block(tmp_path)
    run = tmp_path / "run"
    result = run_b2(config_for([block]), run)
    assert result["state"] == "b2_complete"
    directory = run / "blocks" / "b1"
    accounting = json.loads((directory / "accounting.json").read_text())
    t = accounting["totals"]
    assert t["offered_requests"] == 14 and t["valid_account_requests"] == 13 and t["invalid_account_requests"] == 1
    assert t["jointly_missing_it_ot_requests"] == 1 and t["it_only_missing_requests"] == 1 and t["ot_only_missing_requests"] == 1
    # Primary: included a(100,200,300), e(131072) = 4 requests.
    assert t["c131_included_requests"] == 4
    assert t["c131_included_it_tokens"] == 100 + 200 + 300 + 131072
    assert t["c131_included_ot_tokens"] == 10 + 20 + 30 + 2142826  # output never capped
    reasons = {r: t[f"c131_excluded_{r}"] for r in ("invalid_account", "missing_it_or_ot", "non_finite_it_or_ot", "negative_it_or_ot", "non_integer_it_or_ot", "input_above_cap")}
    assert reasons == {"invalid_account": 1, "missing_it_or_ot": 3, "non_finite_it_or_ot": 1, "negative_it_or_ot": 1, "non_integer_it_or_ot": 1, "input_above_cap": 3}
    # Sensitivity adds 140000 and 163840 (between/at cap); 200000 still excluded.
    assert t["c163_included_requests"] == 6 and t["c163_excluded_input_above_cap"] == 1
    assert t["c163_included_it_tokens"] == t["c131_included_it_tokens"] + 140000 + 163840
    assert accounting["distinct_offered_valid_accounts"] == 6
    assert accounting["c131_distinct_eligible_accounts"] == 2 and accounting["c131_accounts_without_eligible_workload"] == 4
    assert accounting["c163_distinct_eligible_accounts"] == 4
    assert t["ct_known_requests"] == 1 and t["ttft_missing_requests"] == 8 and t["completed_at_missing_requests"] == 1
    primary = load(directory / "primary_cap_131072_account_minute_tokens.parquet")
    assert [(r["user_id"], r["request_count"], r["it_tokens_sum"], r["ot_tokens_sum"]) for r in primary] == [
        ("u2_a", 2, 300.0, 30.0), ("u2_a", 1, 300.0, 30.0), ("u2_e", 1, 131072.0, 2142826.0)]
    assert primary[0]["ct_tokens_sum"] is None and primary[0]["ct_missing_value_requests"] == 2  # unknown, not zero
    assert primary[2]["ct_tokens_sum"] == 4.0 and primary[2]["ct_known_value_requests"] == 1
    assert primary[0]["it_max_valid_request_tokens"] == 200.0
    offered = load(directory / "offered_account_minute_demand.parquet")
    assert sum(r["offered_request_count"] for r in offered) == 13  # valid accounts only, as in round 1
    first = [r for r in offered if r["user_id"] == "u2_a" and r["minute_start"] == T0][0]
    assert (first["offered_request_count"], first["jointly_valid_token_requests"], first["jointly_missing_it_ot_requests"]) == (3, 2, 1)
    assert [(f.name, str(f.type)) for f in pq.read_schema(directory / "offered_account_minute_demand.parquet")] == list(OFFERED_SCHEMA)
    assert [(f.name, str(f.type)) for f in pq.read_schema(directory / "sensitivity_cap_163840_account_minute_tokens.parquet")] == list(SCENARIO_SCHEMA)
    grid = load(directory / "minute_grid.parquet")
    assert len(grid) == 2 * 1440 and grid[0]["minute_start"] == T0
    assert sum(r["c131_requests"] for r in grid) == 4 and sum(1 for r in grid if r["c131_requests"] == 0) == 2880 - 3
    # Source untouched.
    assert sha256_file(block.source_path) == block.source_sha256


def test_resume_reuses_verified_block_and_quarantines_corruption(tmp_path: Path) -> None:
    blocks = [make_block(tmp_path, "b1"), make_block(tmp_path, "b2", ROWS_DAY1 + ROWS_DAY2, T0 + timedelta(days=2))]
    run = tmp_path / "run"
    assert run_b2(config_for(blocks), run, approved_blocks=["b1"])["state"] == "approved_blocks_completed"
    marker = (run / "blocks" / "b1" / "COMPLETE.json").read_bytes()
    second = run_b2(config_for(blocks), run)
    assert second["state"] == "b2_complete" and second["new_blocks"] == ["b2"]
    assert (run / "blocks" / "b1" / "COMPLETE.json").read_bytes() == marker
    # Corrupt a derivative: verification fails, the block is quarantined and rebuilt.
    with (run / "blocks" / "b2" / "minute_grid.parquet").open("ab") as handle:
        handle.write(b"x")
    assert read_status(run, config_for(blocks), verify=True)["verification"]["b2"].startswith("failed")
    third = run_b2(config_for(blocks), run)
    assert third["new_blocks"] == ["b2"] and read_status(run, config_for(blocks), verify=True)["verification"] == {"b1": "verified", "b2": "verified"}
    assert len(list((run / "quarantine").iterdir())) == 1


def test_window_summary_conserves_across_blocks(tmp_path: Path) -> None:
    blocks = [make_block(tmp_path, "b1"), make_block(tmp_path, "b2", ROWS_DAY1 + ROWS_DAY2, T0 + timedelta(days=2))]
    run = tmp_path / "run"
    run_b2(config_for(blocks), run)
    summary = window_summary(duckdb.connect(), run, blocks)
    assert summary["minutes"] == 4 * 1440 and summary["p99_order_statistic_index_one_based"] == math.ceil(5760 * 0.99)
    primary = summary["scenarios"]["primary_cap_131072"]
    assert primary["included_requests"] == 8 and primary["included_it_tokens"] == 2 * (600 + 131072)
    # Same accounts in both blocks: distinct counts are exact, not summed.
    assert summary["distinct_offered_valid_accounts"] == 6 and primary["distinct_eligible_accounts"] == 2
    assert primary["requests_max"] == 2 and primary["it_tokens_max"] == 131072
    assert primary["zero_workload_minutes"] == 5760 - 6
    assert len(primary["it_tokens_busiest_one_percent"]) == busiest_count(5760)


def test_scope_violation_and_zero_day_stop(tmp_path: Path) -> None:
    bad = make_block(tmp_path, "b1", ROWS_DAY1 + ROWS_DAY2)
    write_source(tmp_path / "other.parquet", ROWS_DAY1 + ROWS_DAY2, chute="other")
    mixed = tmp_path / "mixed.parquet"
    pq.write_table(pa.concat_tables([pq.read_table(bad.source_path), pq.read_table(tmp_path / "other.parquet")]), mixed)
    block = B2Block("b1", T0, T0 + timedelta(days=2), mixed, sha256_file(mixed), pq.read_metadata(mixed).num_rows)
    with pytest.raises(B2ValidationError):
        run_b2(config_for([block]), tmp_path / "run1")
    assert list((tmp_path / "run1" / "quarantine").iterdir())
    one_day = make_block(tmp_path, "b9", ROWS_DAY1, days=2)
    with pytest.raises(B2ValidationError, match="cover every day"):
        run_b2(config_for([one_day]), tmp_path / "run2")


def test_checksum_mismatch_and_preflight_gate_stop_before_processing(tmp_path: Path) -> None:
    block = make_block(tmp_path)
    block.source_sha256 = "0" * 64
    with pytest.raises(B2ValidationError, match="checksum"):
        run_b2(config_for([block]), tmp_path / "run1")
    good = make_block(tmp_path, "b2")
    result = run_b2(config_for([good], machine_gate=lambda b: ({"ac_power": False}, ["not on AC power"])), tmp_path / "run2")
    assert result["state"] == "stopped_preflight" and not (tmp_path / "run2" / "blocks" / "b2").exists()
    stopped = run_b2(config_for([good], projected_temp_bytes_per_source_row=1e12), tmp_path / "run3")
    assert stopped["state"] == "stopped_subdivision_required"


def test_incompatible_identity_and_rss_review_stop(tmp_path: Path) -> None:
    block = make_block(tmp_path)
    run = tmp_path / "run"
    result = run_b2(config_for([block], rss_review_bytes=1), run)
    assert result["state"] == "stopped_rss_review" and (run / "blocks" / "b1" / "COMPLETE.json").exists()
    with pytest.raises(B2Error, match="incompatible"):
        run_b2(config_for([block], rss_review_bytes=2), run)


def test_machine_gate_conditions() -> None:
    gate = machine_state.MachineGate(
        min_available_bytes=100, min_free_disk_bytes=100, disk_path=".", duplicate_patterns=("x",),
        pressure_reader=lambda: 2, available_reader=lambda: 200, swap_reader=lambda: (1.0, 2.0), ac_reader=lambda: True,
        disk_reader=lambda p: 200, process_reader=lambda patterns, pid: [],
    )
    state, failures = machine_state.check(gate)
    assert failures == [] and state["memory_pressure_level"] == 2
    gate.pressure_reader, gate.ac_reader, gate.available_reader = (lambda: 4), (lambda: False), (lambda: 50)
    gate.process_reader = lambda patterns, pid: ["123 x"]
    _, failures = machine_state.check(gate)
    assert len(failures) == 4


def test_source_profile_histogram_rule_matches_quantile_disc_and_order_statistic(tmp_path: Path) -> None:
    import random

    from src.source_profile import block_profile, disc_from_histogram, merge

    rng = random.Random(7)
    rows = [("u2_a", i % 2000, float(rng.choice([1, 2, 2, 3, 50, 4000, 131073])), float(rng.randint(1, 9)), None, 1.0, True) for i in range(3000)]
    rows += [("u2_b", 5, None, None, None, None, False)]
    path = tmp_path / "p.parquet"
    write_source(path, rows)
    profile = block_profile(duckdb.connect(), path)  # asserts histogram rule == quantile_disc per field
    values = [r[2] for r in rows if r[2] is not None]
    for q in (0.5, 0.9, 0.99, 0.999, 0.9999):
        assert profile["it_quantile_disc"][str(q)] == order_statistic(values, q)
    hist = merge([[(1.0, 2), (3.0, 1)], [(1.0, 1), (2.0, 4)]])
    assert hist == [(1.0, 3), (2.0, 4), (3.0, 1)]
    assert disc_from_histogram(hist, 0.5) == order_statistic([1, 1, 1, 2, 2, 2, 2, 3], 0.5) == 2.0
    assert profile["it_ot_both_null"] == 1 and profile["rows"] == 3001
