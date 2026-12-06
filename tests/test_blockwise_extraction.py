"""Synthetic-only tests for the B0 block-wise checkpointed extractor (no network access)."""

from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
import json
import math
from pathlib import Path
import subprocess
import sys
import textwrap

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import blockwise_extraction as bx
from src import checkpointed_rotation
from src.dataset_catalog import RemoteParquetMetadata, map_shard_row_groups

WORKSPACE = Path(__file__).resolve().parents[1]
D0 = datetime(1970, 3, 21)
WINDOW_END = D0 + timedelta(days=6)
CHUTE = "sel-chute"
ROUND = 2
US = timedelta(microseconds=1)


# ---------------------------------------------------------------------------
# Synthetic fixture
# ---------------------------------------------------------------------------


def _rows(*, skip_selected_day: int | None = None, duplicate_ids: tuple[tuple[datetime, int], ...] = ()) -> list[dict]:
    """Rows every 20 minutes over [D0-12h, end+12h), plus exact boundary rows."""
    times = []
    t = D0 - timedelta(hours=12)
    while t < WINDOW_END + timedelta(hours=12):
        times.append(t)
        t += timedelta(minutes=20)
    times += [D0 - US, D0, D0 + timedelta(days=2) - US, D0 + timedelta(days=2), WINDOW_END - US, WINDOW_END]
    times.sort()
    users = ["u1", "u2", "u3", "", "  ", None, "u4"]
    it_values = [100.0, 7.0, None, float("nan"), -5.0, 1.5, 200_000.0, 140_000.0, float("inf"), 0.0, 33.0]
    ot_values = [1.0, None, 2.0, 3.0, float("nan"), -1.0, 4.5, 9.0]
    ct_values = [None, None, None, 3.0, None, float("nan"), None]
    rows = []
    for n, started in enumerate(times):
        chute = CHUTE if n % 3 else "other-chute"
        if skip_selected_day is not None and chute == CHUTE and D0 + timedelta(days=skip_selected_day) <= started < D0 + timedelta(days=skip_selected_day + 1):
            chute = "other-chute"
        rows.append(
            {
                "invocation_id": 1_000 + n,
                "function_name": "chat",
                "chute_id": chute,
                "user_id": users[n % len(users)],
                "rehash_round": ROUND,
                "instance_id": f"i{n % 5}",
                "started_at": started,
                "completed_at": None if n % 13 == 0 else started + timedelta(seconds=3),
                "it": it_values[n % len(it_values)],
                "ot": ot_values[n % len(ot_values)],
                "ct": ct_values[n % len(ct_values)],
                "ttft": None if n % 11 == 0 else 0.25,
            }
        )
    for when, invocation_id in duplicate_ids:
        index = min(range(len(rows)), key=lambda i: abs(rows[i]["started_at"] - when) if rows[i]["chute_id"] == CHUTE else timedelta(days=999))
        rows[index]["invocation_id"] = invocation_id
    return rows


SCHEMA = pa.schema(
    [
        ("invocation_id", pa.int64()),
        ("function_name", pa.string()),
        ("chute_id", pa.string()),
        ("user_id", pa.string()),
        ("rehash_round", pa.int32()),
        ("instance_id", pa.string()),
        ("started_at", pa.timestamp("us")),
        ("completed_at", pa.timestamp("us")),
        ("it", pa.float32()),
        ("ot", pa.float32()),
        ("ct", pa.float32()),
        ("ttft", pa.float32()),
    ]
)


def _write_shards(directory: Path, rows: list[dict], row_group_size: int = 37) -> dict[int, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    cut1, cut2 = len(rows) // 3, 2 * len(rows) // 3
    paths = {}
    for shard, part in ((7, rows[:cut1]), (8, rows[cut1:cut2]), (9, rows[cut2:])):
        path = directory / f"train-{shard:05d}.parquet"
        pq.write_table(pa.Table.from_pylist(part, schema=SCHEMA), path, row_group_size=row_group_size, compression="zstd")
        paths[shard] = path
    return paths


def _local_reader(path: Path):
    def reader(file_url, file_size, *, max_footer_bytes):
        return RemoteParquetMetadata(metadata=pq.read_metadata(path), footer_bytes=0, bytes_transferred=0)

    return reader


LIMITS = {
    "per_block_http_review_ratio": 1.28,
    "per_block_http_hard_ratio": 1.50,
    "inflight_received_bytes_hard_ratio": 1.60,
    "inflight_received_bytes_hard_allowance": 1_000,
    "cumulative_http_hard_bytes": 10**12,
    "rss_review_bytes": 4 * 1024**3,
    "rss_hard_bytes": 6 * 1024**3,
    "duckdb_temp_hard_bytes": 30_000_000_000,
    "projected_temp_subdivision_trigger_bytes": 27_000_000_000,
    "free_disk_margin_bytes": 1_000,
    "per_block_timeout_seconds": 600,
}
ESTIMATION = {
    "selected_model_share_low": 0.35,
    "selected_model_share_high": 0.70,
    "http_to_projection_ratio_high": 1.28,
    "footer_allowance_bytes_per_shard": 0,
    "source_bytes_per_selected_row": 16.3,
    "validation_temp_bytes_per_selected_row": 230.4,
    "peak_rss_bytes_expected_range": [1, 2],
}


def _make_plan(shard_paths: dict[int, Path], **overrides) -> dict:
    shard_files, row_groups = [], []
    for shard, path in sorted(shard_paths.items()):
        mapping = map_shard_row_groups(str(path), path.stat().st_size, metadata_reader=_local_reader(path))
        summaries = [
            {
                "index": rg.index,
                "num_rows": rg.num_rows,
                "started_at_min": rg.started_at_min,
                "started_at_max": rg.started_at_max,
                "rehash_round_min": rg.rehash_round_min,
                "rehash_round_max": rg.rehash_round_max,
                "compressed_column_sizes": rg.compressed_column_sizes,
            }
            for rg in mapping.row_groups
        ]
        row_groups += bx.row_group_records_from_footer(shard, summaries)
        metadata = pq.read_metadata(path)
        shard_files.append({"shard": shard, "path": path.name, "file_size": path.stat().st_size, "num_rows": metadata.num_rows, "num_row_groups": metadata.num_row_groups})
    arguments = dict(
        plan_id="synthetic",
        dataset_repository="synthetic/local",
        dataset_revision="synthetic",
        chute_id=CHUTE,
        model_name="synthetic-model",
        rehash_round=ROUND,
        window_start=D0,
        window_end=WINDOW_END,
        block_length=timedelta(days=2),
        shard_files=shard_files,
        row_groups=row_groups,
        estimation=ESTIMATION,
        limits=LIMITS,
    )
    arguments.update(overrides)
    return bx.build_acquisition_plan(**arguments)


def _write_plan(path: Path, plan: dict) -> str:
    data = bx.canonical_json_bytes(plan)
    path.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


class Fixture:
    def __init__(self, root: Path, rows: list[dict] | None = None, plan_overrides: dict | None = None, limit_overrides: dict | None = None):
        self.root = root
        self.rows = rows if rows is not None else _rows()
        self.shards = _write_shards(root / "shards", self.rows)
        limits = {**LIMITS, **(limit_overrides or {})}
        self.plan = _make_plan(self.shards, limits=limits, **(plan_overrides or {}))
        self.plan_path = root / "plan.json"
        self.plan_sha = _write_plan(self.plan_path, self.plan)
        self.run_dir = root / "run"

    def config(self, **overrides) -> bx.ExtractionConfig:
        arguments = dict(
            plan_path=self.plan_path,
            expected_plan_sha256=self.plan_sha,
            source_locations={shard: str(path) for shard, path in self.shards.items()},
            remote=False,
            install_signal_handlers=False,
            crash_diagnostics=False,
            sample_interval_seconds=0.05,
            received_bytes_reader=None,
            free_disk_reader=lambda path: 10**13,
        )
        arguments.update(overrides)
        return bx.ExtractionConfig(**arguments)

    def run(self, blocks=("b1", "b2", "b3"), **overrides):
        return bx.run_blockwise_extraction(self.config(**overrides), self.run_dir, approved_blocks=list(blocks))

    def expected(self, start: datetime, end: datetime) -> list[dict]:
        return sorted(
            (row for row in self.rows if row["chute_id"] == CHUTE and row["rehash_round"] == ROUND and start <= row["started_at"] < end),
            key=lambda row: row["invocation_id"],
        )

    def extracted(self, block_ids) -> list[dict]:
        rows = []
        for block_id in block_ids:
            rows += pq.read_table(self.run_dir / "blocks" / block_id / "source.parquet").to_pylist()
        return sorted(rows, key=lambda row: row["invocation_id"])

    def events(self) -> list[dict]:
        return [json.loads(line) for line in (self.run_dir / "events.jsonl").read_text().splitlines()]


def _comparable(rows: list[dict]) -> list[tuple]:
    def norm(value):
        if isinstance(value, float):
            if math.isnan(value):
                return "nan"
            return float(pa.scalar(value, pa.float32()).as_py())
        return value

    return [tuple(norm(row[name]) for name in bx.SOURCE_COLUMNS) for row in rows]


# ---------------------------------------------------------------------------
# Plan tests
# ---------------------------------------------------------------------------


def test_locked_real_plan_reconciles_with_gate_a3_totals() -> None:
    sys.path.insert(0, str(WORKSPACE / "scripts"))
    import run_step_5_blockwise_extraction as launcher

    plan, sha = bx.load_locked_plan(launcher.PLAN_PATH, launcher.LOCKED_PLAN_SHA256, expected_reconciliation=launcher.EXPECTED_RECONCILIATION)
    assert sha == launcher.LOCKED_PLAN_SHA256
    assert [block["block_id"] for block in plan["blocks"]] == ["b1", "b2", "b3", "b4", "b5", "b6"]
    assert plan["blocks"][0]["start_inclusive"] == "1970-03-21 00:00:00" and plan["blocks"][-1]["end_exclusive"] == "1970-05-02 00:00:00"
    assert all(a["end_exclusive"] == b["start_inclusive"] for a, b in zip(plan["blocks"], plan["blocks"][1:]))
    assert plan["reconciliation"]["boundary_reread_row_group_keys"] == ["8:28", "9:11", "9:128", "10:108", "11:87"]
    assert [block["exact_projected_compressed_bytes"] for block in plan["blocks"]] == [
        2_261_962_173, 1_816_721_524, 1_765_678_531, 1_779_355_526, 1_756_141_492, 1_760_134_332,
    ]
    assert plan["rehash_round"] == 2 and plan["projected_columns"] == list(bx.SOURCE_COLUMNS)
    assert set(launcher.source_locations(plan)) == {7, 8, 9, 10, 11, 12}


def test_plan_reconciliation_and_tamper_rejection(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    plan = fixture.plan
    rec = plan["reconciliation"]
    assert rec["block_total_projected_compressed_bytes"] - rec["single_pass_projected_compressed_bytes"] == rec["boundary_reread_bytes"] == rec["boundary_reread_bytes_by_block_sum"]
    assert rec["boundary_reread_bytes"] > 0  # the synthetic row groups straddle block boundaries
    tampered = json.loads(json.dumps(plan))
    tampered["blocks"][1]["exact_projected_compressed_bytes"] += 1
    with pytest.raises(bx.PlanValidationError):
        bx.verify_plan(tampered)
    tampered = json.loads(json.dumps(plan))
    tampered["row_groups"][3]["compressed_bytes_12_fields"] += 1
    with pytest.raises(bx.PlanValidationError):
        bx.verify_plan(tampered)
    with pytest.raises(bx.IncompatibleRunError):
        bx.load_locked_plan(fixture.plan_path, "0" * 64)
    with pytest.raises(bx.PlanValidationError):
        bx.verify_plan(plan, expected_reconciliation={"unique_overlapping_row_groups": rec["unique_overlapping_row_groups"] + 1})


def test_plan_rejects_mixed_round_row_groups_inside_window(tmp_path: Path) -> None:
    rows = _rows()
    for row in rows:
        if D0 + timedelta(days=3) <= row["started_at"] < D0 + timedelta(days=3, hours=1):
            row["rehash_round"] = 3
    shards = _write_shards(tmp_path / "shards", rows)
    with pytest.raises(bx.PlanValidationError, match="not wholly in rehash round"):
        _make_plan(shards)


def test_scoped_query_filters_model_round_and_half_open_bounds(tmp_path: Path) -> None:
    start, end = D0, D0 + timedelta(days=1)
    rows = [
        {**_rows()[0], "invocation_id": 1, "chute_id": CHUTE, "rehash_round": 2, "started_at": start},
        {**_rows()[0], "invocation_id": 2, "chute_id": CHUTE, "rehash_round": 2, "started_at": end - US},
        {**_rows()[0], "invocation_id": 3, "chute_id": CHUTE, "rehash_round": 2, "started_at": end},
        {**_rows()[0], "invocation_id": 4, "chute_id": CHUTE, "rehash_round": 2, "started_at": start - US},
        {**_rows()[0], "invocation_id": 5, "chute_id": CHUTE, "rehash_round": 1, "started_at": start + timedelta(hours=1)},
        {**_rows()[0], "invocation_id": 6, "chute_id": "other", "rehash_round": 2, "started_at": start + timedelta(hours=1)},
    ]
    path = tmp_path / "mixed.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), path)
    query, parameters = bx.scoped_source_query(f"[{bx._sql_literal(str(path))}]", {"chute_id": CHUTE, "rehash_round": 2}, {"start_inclusive": "1970-03-21 00:00:00", "end_exclusive": "1970-03-22 00:00:00"})
    ids = sorted(row[0] for row in duckdb.connect().execute(query, parameters).fetchall())
    assert ids == [1, 2]


# ---------------------------------------------------------------------------
# End-to-end runner tests
# ---------------------------------------------------------------------------


def test_full_run_preserves_values_bounds_and_profiles(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    result = fixture.run()
    assert result["state"] == "dataset_complete"
    assert _comparable(fixture.extracted(["b1", "b2", "b3"])) == _comparable(fixture.expected(D0, WINDOW_END))
    for n, block_id in enumerate(["b1", "b2", "b3"]):
        start, end = D0 + timedelta(days=2 * n), D0 + timedelta(days=2 * n + 2)
        assert _comparable(fixture.extracted([block_id])) == _comparable(fixture.expected(start, end))
    b1_times = {row["started_at"] for row in fixture.extracted(["b1"])}
    b2_times = {row["started_at"] for row in fixture.extracted(["b2"])}
    assert D0 in b1_times and D0 - US not in b1_times
    assert D0 + timedelta(days=2) in b2_times and D0 + timedelta(days=2) not in b1_times
    all_times = {row["started_at"] for row in fixture.extracted(["b1", "b2", "b3"])}
    assert WINDOW_END - US in all_times and WINDOW_END not in all_times
    manifest = json.loads((fixture.run_dir / "blocks" / "b1" / "manifest.json").read_text())
    summary = manifest["validation"]["summary"]
    expected = fixture.expected(D0, D0 + timedelta(days=2))
    assert summary["request_count"] == len(expected)
    assert summary["it_null"] == sum(row["it"] is None for row in expected)
    assert summary["it_non_finite"] == sum(row["it"] is not None and not math.isfinite(row["it"]) for row in expected)
    assert summary["it_negative"] == sum(row["it"] is not None and math.isfinite(row["it"]) and row["it"] < 0 for row in expected)
    assert summary["it_valid_above_131072"] == sum(row["it"] in (200_000.0, 140_000.0) for row in expected)
    assert summary["it_valid_above_163840"] == sum(row["it"] == 200_000.0 for row in expected)
    assert summary["ct_null"] == sum(row["ct"] is None for row in expected)
    assert summary["invalid_account_rows"] == sum(row["user_id"] is None or not row["user_id"].strip() for row in expected)
    valid_it = [int(row["it"]) for row in expected if row["it"] is not None and math.isfinite(row["it"]) and row["it"] >= 0 and row["it"] == int(row["it"])]
    assert summary["it_valid_sum"] == sum(valid_it)
    assert sum(day["requests"] for day in manifest["validation"]["days"]) == len(expected)
    assert len(manifest["validation"]["days"]) == 2
    dataset = json.loads((fixture.run_dir / "DATASET_COMPLETE.json").read_text())
    assert dataset["totals"]["request_count"] == len(fixture.expected(D0, WINDOW_END))
    assert dataset["coverage"]["fully_covered_days"] == 6 and dataset["coverage"]["zero_request_full_days"] == []
    status = bx.read_run_status(fixture.run_dir, plan=fixture.plan, verify=True)
    assert status["verification"] == {"b1": "verified", "b2": "verified", "b3": "verified"}
    # Source identity, schema and checksums are recorded.
    assert manifest["source_identity"]["shards"] and manifest["artifact"]["sha256"] == hashlib.sha256((fixture.run_dir / "blocks" / "b1" / "source.parquet").read_bytes()).hexdigest()
    assert manifest["validation"]["schema"] == bx.SOURCE_ARROW_TYPES


def test_approved_subset_then_resume_without_recomputing(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    first = fixture.run(blocks=["b1"])
    assert first["state"] == "approved_blocks_completed" and first["completed_blocks"] == ["b1"]
    assert sorted(path.name for path in (fixture.run_dir / "blocks").iterdir()) == ["b1"]
    b1_sha = hashlib.sha256((fixture.run_dir / "blocks" / "b1" / "source.parquet").read_bytes()).hexdigest()
    second = fixture.run(blocks=["b1", "b2", "b3"])
    assert second["state"] == "dataset_complete" and second["new_blocks"] == ["b2", "b3"]
    started = [event["block_id"] for event in fixture.events() if event["event"] == "block_started"]
    assert started == ["b1", "b2", "b3"]  # b1 was extracted exactly once
    assert hashlib.sha256((fixture.run_dir / "blocks" / "b1" / "source.parquet").read_bytes()).hexdigest() == b1_sha
    with pytest.raises(ValueError):
        fixture.run(blocks=["b9"])


def test_subdivision_preserves_exact_coverage_and_records_rereads(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    fixture.run_dir.mkdir()
    with pytest.raises(bx.PlanValidationError):
        bx.record_subdivision(fixture.run_dir, fixture.plan, fixture.plan_sha, "b2", [D0 + timedelta(days=5)], "outside")
    with pytest.raises(bx.PlanValidationError):
        bx.record_subdivision(fixture.run_dir, fixture.plan, fixture.plan_sha, "b2", [D0 + timedelta(days=3, seconds=30)], "not minute aligned")
    entries = bx.record_subdivision(fixture.run_dir, fixture.plan, fixture.plan_sha, "b2", [D0 + timedelta(days=3), D0 + timedelta(days=3, hours=12)], "synthetic test")
    assert [entry["block_id"] for entry in entries] == ["b2.1", "b2.2", "b2.3"]
    parent = fixture.plan["blocks"][1]
    assert entries[0]["subdivision_additional_reread_bytes_total"] == sum(e["exact_projected_compressed_bytes"] for e in entries) - parent["exact_projected_compressed_bytes"] >= 0
    result = fixture.run(blocks=["b1", "b2", "b3"])
    assert result["state"] == "dataset_complete"
    assert _comparable(fixture.extracted(["b2.1", "b2.2", "b2.3"])) == _comparable(fixture.expected(D0 + timedelta(days=2), D0 + timedelta(days=4)))
    assert _comparable(fixture.extracted(["b1", "b2.1", "b2.2", "b2.3", "b3"])) == _comparable(fixture.expected(D0, WINDOW_END))
    history = json.loads((fixture.run_dir / "subdivisions.json").read_text())["history"]
    assert history[0]["additional_reread_bytes"] == entries[0]["subdivision_additional_reread_bytes_total"]
    with pytest.raises(bx.PlanValidationError, match="already complete"):
        bx.record_subdivision(fixture.run_dir, fixture.plan, fixture.plan_sha, "b2", [D0 + timedelta(days=3)], "after completion")


def test_zero_request_day_stops_further_acquisition(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path, rows=_rows(skip_selected_day=3))
    result = fixture.run()
    assert result["state"] == "stopped_zero_request_day"
    assert result["coverage"]["zero_request_full_days"] == ["1970-03-24 00:00:00"]
    assert result["completed_blocks"] == ["b1", "b2"] and result["remaining_blocks"] == ["b3"]
    again = fixture.run()  # the stop persists; nothing new is extracted
    assert again["state"] == "stopped_zero_request_day" and again["new_blocks"] == []


def test_duplicate_invocation_within_block_is_rejected_and_quarantined(tmp_path: Path) -> None:
    rows = _rows()
    selected = [row for row in rows if row["chute_id"] == CHUTE and D0 <= row["started_at"] < D0 + timedelta(days=1)]
    selected[5]["invocation_id"] = selected[2]["invocation_id"]
    fixture = Fixture(tmp_path, rows=rows)
    with pytest.raises(bx.BlockValidationError, match="duplicate invocation IDs within"):
        fixture.run(blocks=["b1"])
    assert not (fixture.run_dir / "blocks" / "b1").exists()
    assert list((fixture.run_dir / "quarantine").iterdir()) and list((fixture.run_dir / "failures").iterdir())
    assert json.loads((fixture.run_dir / "run_status.json").read_text())["state"] == "failed"


def test_duplicate_invocation_across_blocks_is_detected_exactly(tmp_path: Path) -> None:
    rows = _rows()
    first = next(row for row in rows if row["chute_id"] == CHUTE and D0 + timedelta(hours=2) <= row["started_at"])
    later = next(row for row in rows if row["chute_id"] == CHUTE and D0 + timedelta(days=4, hours=2) <= row["started_at"])
    later["invocation_id"] = first["invocation_id"]
    fixture = Fixture(tmp_path, rows=rows)
    assert fixture.run(blocks=["b1", "b2"])["state"] == "approved_blocks_completed"
    with pytest.raises(bx.BlockValidationError, match="earlier completed blocks"):
        fixture.run(blocks=["b3"])
    assert sorted(path.name for path in (fixture.run_dir / "blocks").iterdir()) == ["b1", "b2"]
    manifest = json.loads((fixture.run_dir / "blocks" / "b2" / "manifest.json").read_text())
    assert manifest["validation"]["cross_block_duplicates"]["checked_against"][0]["block_id"] == "b1"


def test_exception_mid_block_then_resume(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)

    def hook(stage: str, block_id: str) -> None:
        if stage == "after_copy" and block_id == "b2":
            raise RuntimeError("synthetic failure after copy")

    with pytest.raises(RuntimeError, match="synthetic failure"):
        bx.run_blockwise_extraction(fixture.config(), fixture.run_dir, approved_blocks=["b1", "b2", "b3"], fault_hook=hook)
    assert sorted(path.name for path in (fixture.run_dir / "blocks").iterdir()) == ["b1"]
    failures = list((fixture.run_dir / "failures").iterdir())
    assert failures and json.loads(failures[0].read_text())["block_id"] == "b2"
    assert fixture.run()["state"] == "dataset_complete"
    assert [event["block_id"] for event in fixture.events() if event["event"] == "block_completed"] == ["b1", "b2", "b3"]


def test_sigkill_after_marker_before_rename_is_quarantined_and_redone(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    script = textwrap.dedent(
        f"""
        import os, sys
        sys.path.insert(0, {str(WORKSPACE)!r})
        from pathlib import Path
        from src import blockwise_extraction as bx
        config = bx.ExtractionConfig(plan_path=Path({str(fixture.plan_path)!r}), expected_plan_sha256={fixture.plan_sha!r},
            source_locations={{k: v for k, v in {dict((k, str(v)) for k, v in fixture.shards.items())!r}.items()}}, remote=False,
            install_signal_handlers=False, crash_diagnostics=True, received_bytes_reader=None, free_disk_reader=lambda p: 10**13)
        def hook(stage, block_id):
            if stage == "after_marker" and block_id == "b1":
                os._exit(9)
        bx.run_blockwise_extraction(config, Path({str(fixture.run_dir)!r}), approved_blocks=["b1"], fault_hook=hook)
        """
    )
    completed = subprocess.run([sys.executable, "-c", script], cwd=WORKSPACE, capture_output=True, text=True, timeout=120)
    assert completed.returncode == 9
    leftovers = [path.name for path in (fixture.run_dir / "blocks").iterdir()]
    assert len(leftovers) == 1 and leftovers[0].startswith(".tmp-b1-")
    assert (fixture.run_dir / "blocks" / leftovers[0] / "COMPLETE.json").exists()  # marker alone is not completion
    result = fixture.run(blocks=["b1"])
    assert result["state"] == "approved_blocks_completed" and result["new_blocks"] == ["b1"]
    assert any(event["event"] == "quarantined" for event in fixture.events())


def test_corrupted_completed_block_is_quarantined_not_reused(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    fixture.run(blocks=["b1"])
    source = fixture.run_dir / "blocks" / "b1" / "source.parquet"
    data = bytearray(source.read_bytes())
    data[len(data) // 2] ^= 0xFF
    source.write_bytes(bytes(data))
    with pytest.raises(bx.CheckpointValidationError, match="quarantined"):
        fixture.run(blocks=["b1"])
    assert not (fixture.run_dir / "blocks" / "b1").exists()
    assert any("b1" in path.name for path in (fixture.run_dir / "quarantine").iterdir())
    assert fixture.run(blocks=["b1"])["new_blocks"] == ["b1"]  # re-extracted only on a later, explicit run


def test_incompatible_plan_or_source_identity_is_rejected(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    fixture.run(blocks=["b1"])
    changed = json.loads(json.dumps(fixture.plan))
    changed["limits"]["rss_review_bytes"] += 1
    other_plan = tmp_path / "other_plan.json"
    other_sha = _write_plan(other_plan, changed)
    with pytest.raises(bx.IncompatibleRunError, match="plan_sha256"):
        bx.run_blockwise_extraction(fixture.config(plan_path=other_plan, expected_plan_sha256=other_sha), fixture.run_dir, approved_blocks=["b1"])
    with pytest.raises(bx.IncompatibleRunError):
        fixture.run(expected_plan_sha256="f" * 64)
    # Rewrite a source shard with a different row-group layout: footer identity no longer matches.
    table = pq.read_table(fixture.shards[8])
    pq.write_table(table, fixture.shards[8], row_group_size=50)
    with pytest.raises(bx.SourceIdentityError):
        fixture.run(blocks=["b2"])
    assert not (fixture.run_dir / "blocks" / "b2").exists()


def test_resource_preflight_and_monitor_stops(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    with pytest.raises(bx.ResourceLimitExceeded, match="free disk"):
        fixture.run(blocks=["b1"], free_disk_reader=lambda path: 0)
    with pytest.raises(bx.ResourceLimitExceeded, match="review limit"):
        fixture.run(blocks=["b1"], rss_reader=lambda: 5 * 1024**3)
    calls = {"n": 0}

    def rss() -> int:
        calls["n"] += 1
        return 10**9 if calls["n"] <= 2 else 7 * 1024**3

    with pytest.raises(bx.ResourceLimitExceeded, match="hard limit"):
        fixture.run(blocks=["b1"], rss_reader=rss)
    assert not (fixture.run_dir / "blocks" / "b1").exists()
    trigger = Fixture(tmp_path / "trigger", limit_overrides={"projected_temp_subdivision_trigger_bytes": 1})
    with pytest.raises(bx.ResourceLimitExceeded, match="subdivide"):
        trigger.run(blocks=["b1"])


def test_transfer_budget_stop_conditions(tmp_path: Path) -> None:
    fixture = Fixture(tmp_path)
    projected = fixture.plan["blocks"][0]["exact_projected_compressed_bytes"]

    def huge_log(connection):
        return [{"method": "GET", "range": "bytes=0-1", "status": "PartialContent_206", "content_length": projected * 2, "url": "x"}]

    result = fixture.run(blocks=["b1", "b2"], http_log_reader=huge_log)
    assert result["state"] == "stopped_transfer_hard_limit" and result["completed_blocks"] == ["b1"]

    def review_log(connection):
        return [{"method": "GET", "range": "bytes=0-1", "status": "PartialContent_206", "content_length": int(projected * 1.3), "url": "x"}]

    review = Fixture(tmp_path / "review")
    assert review.run(blocks=["b1", "b2"], http_log_reader=review_log)["state"] == "stopped_transfer_review"
    cumulative = Fixture(tmp_path / "cumulative", limit_overrides={"cumulative_http_hard_bytes": 1})
    with pytest.raises(bx.TransferLimitExceeded, match="cumulative"):
        cumulative.run(blocks=["b1"])
    counter = {"bytes": 0}

    def received() -> int:
        counter["bytes"] += 10**12
        return counter["bytes"]

    inflight = Fixture(tmp_path / "inflight")
    with pytest.raises(bx.TransferLimitExceeded, match="in-flight"):
        inflight.run(blocks=["b1"], received_bytes_reader=received)
    assert not (inflight.run_dir / "blocks" / "b1").exists()


def test_summarize_http_log_flags_non_range_full_get() -> None:
    summary = bx.summarize_http_log([
        {"method": "GET", "range": "bytes=0-9", "status": "PartialContent_206", "content_length": 10},
        {"method": "HEAD", "range": None, "status": "OK_200", "content_length": 999},
        {"method": "GET", "range": None, "status": "OK_200", "content_length": 5},
    ])
    assert summary["response_content_length_bytes"] == 15 and summary["non_range_get_200_responses"] == 1


def test_round_one_rotation_implementation_is_unchanged() -> None:
    assert checkpointed_rotation.implementation_fingerprint() == "da7e62d50eca39a74ce2d3d5685e923e2fadb9ed1097156adb8b7a0ccb12b9e8"
