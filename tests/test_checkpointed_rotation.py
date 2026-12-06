"""Synthetic regression tests for the single-process checkpointed rotation runner.

No empirical data are read.  Every fixture is a tiny synthetic sparse
account-minute derivative written under pytest's ``tmp_path``.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import textwrap

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.checkpointed_rotation import (
    DRAW_MARKER_FILE,
    STATISTICS_FILE,
    VECTOR_FILE,
    CheckpointValidationError,
    IncompatibleRunError,
    RunLockedError,
    RunnerConfig,
    RunPaths,
    _acquire_lock,
    _vectors_table,
    _statistics_table,
    atomic_write_json,
    read_run_status,
    run_checkpointed_rotation,
    sha256_file,
    validate_draw_checkpoint,
)
from src.dataset_catalog import compute_account_rotation_draw, run_account_rotation_draws, summarize_account_minute_derivative


REPOSITORY = Path(__file__).resolve().parents[1]
START = datetime(1970, 1, 29)
DAY = 4  # synthetic "day" length in minutes; the approved design needs 14 days


def _write_derivative(path: Path, accounts: int = 13, day_minutes: int = DAY, seed_shift: int = 0) -> Path:
    total = 14 * day_minutes
    users, minutes, requests, inputs, outputs = [], [], [], [], []
    for account in range(accounts):
        for burst in range(3):
            users.append(f"u{account:03d}")
            minutes.append(START + timedelta(minutes=(account * 7 + burst * 5 + seed_shift) % total))
            requests.append(1 + account % 4 + burst)
            # Integer-valued doubles, including values far above 2**32.
            inputs.append(float(3_000_000_000_000 + 1_000 * account + burst))
            outputs.append(float(account * 3 + burst))
    pq.write_table(
        pa.table(
            {
                "user_id": pa.array(users, type=pa.string()),
                "minute_start": pa.array(minutes, type=pa.timestamp("us")),
                "request_count": pa.array(requests, type=pa.int64()),
                "it_tokens_sum": pa.array(inputs, type=pa.float64()),
                "ot_tokens_sum": pa.array(outputs, type=pa.float64()),
            }
        ),
        path,
    )
    return path


def _config(derivative: Path, day_minutes: int = DAY, **overrides: object) -> RunnerConfig:
    base = RunnerConfig(
        derivative_path=derivative,
        window_start=START,
        window_end=START + timedelta(minutes=14 * day_minutes),
        master_seed=20_261_205,
        day_minutes=day_minutes,
        sample_interval_seconds=0.05,
        heartbeat_interval_seconds=0.1,
        crash_diagnostics=False,
        install_signal_handlers=False,
    )
    return replace(base, **overrides)


def _draw_tables(run_directory: Path, draw_index: int) -> tuple[pa.Table, pa.Table, str, str]:
    directory = RunPaths(run_directory).draw_directory(draw_index)
    return (
        pq.read_table(directory / VECTOR_FILE),
        pq.read_table(directory / STATISTICS_FILE),
        sha256_file(directory / VECTOR_FILE),
        sha256_file(directory / STATISTICS_FILE),
    )


def _assert_same_draws(first: Path, second: Path, draws: int) -> None:
    for draw_index in range(draws):
        left, right = _draw_tables(first, draw_index), _draw_tables(second, draw_index)
        assert left[0].equals(right[0]), f"vectors differ for draw {draw_index}"
        assert left[1].equals(right[1]), f"statistics differ for draw {draw_index}"
        assert left[2:] == right[2:], f"Parquet bytes differ for draw {draw_index}"


@pytest.fixture()
def derivative(tmp_path: Path) -> Path:
    return _write_derivative(tmp_path / "derivative.parquet")


@pytest.fixture()
def reference_run(tmp_path: Path, derivative: Path) -> Path:
    run_directory = tmp_path / "reference"
    result = run_checkpointed_rotation(_config(derivative), run_directory, target_draws=4)
    assert result["state"] == "completed"
    return run_directory


def _subprocess_runner(tmp_path: Path, derivative: Path, run_directory: Path, hook: dict, **config: object) -> subprocess.CompletedProcess:
    """Run the runner in a child Python process with an injected fault."""
    script = tmp_path / "child_runner.py"
    script.write_text(
        textwrap.dedent(
            f"""
            import json, os, signal, sys, time
            from datetime import datetime, timedelta
            from pathlib import Path
            sys.path.insert(0, {str(REPOSITORY)!r})
            from src.checkpointed_rotation import RunnerConfig, run_checkpointed_rotation
            hook = json.loads({json.dumps(json.dumps(hook))})
            def fault(stage, draw_index):
                if stage == hook["stage"] and draw_index == hook["draw"]:
                    if hook["action"] == "sigkill":
                        os.kill(os.getpid(), signal.SIGKILL)
                    elif hook["action"] == "sigterm":
                        os.kill(os.getpid(), signal.SIGTERM)
                        time.sleep(5)
                    elif hook["action"] == "hang":
                        time.sleep(30)
            config = RunnerConfig(
                derivative_path=Path({str(derivative)!r}),
                window_start=datetime(1970, 1, 29),
                window_end=datetime(1970, 1, 29) + timedelta(minutes={14 * DAY}),
                master_seed=20261205,
                day_minutes={DAY},
                sample_interval_seconds=0.05,
                heartbeat_interval_seconds=0.1,
                **json.loads({json.dumps(json.dumps(config))}),
            )
            run_checkpointed_rotation(config, Path({str(run_directory)!r}), target_draws=4, fault_hook=fault)
            """
        )
    )
    return subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=120)


# ---------------------------------------------------------------------------
# Methodology unchanged and deterministic resumption
# ---------------------------------------------------------------------------


def test_checkpointed_draws_equal_the_approved_in_memory_implementation(derivative: Path, reference_run: Path) -> None:
    legacy = run_account_rotation_draws(
        str(derivative), START, START + timedelta(minutes=14 * DAY), duckdb.connect(),
        master_seed=20_261_205, draw_count=4, day_minutes=DAY,
    )
    for draw_index in range(4):
        records = [record for record in legacy.draws if record.draw_index == draw_index]
        vectors, statistics, _, _ = _draw_tables(reference_run, draw_index)
        assert vectors.equals(_vectors_table(records))
        assert statistics.equals(_statistics_table(records))
    identity = json.loads(RunPaths(reference_run).identity.read_text())
    assert identity["top_input_accounts"] == list(legacy.top_input_accounts)
    assert identity["account_ordering"]["count"] == 13


def test_single_draw_is_independent_of_previously_computed_draws(derivative: Path) -> None:
    connection = duckdb.connect()
    summary, order, top = summarize_account_minute_derivative(str(derivative), connection)
    kwargs = dict(summary=summary, account_order=order, top_input_accounts=top, master_seed=20_261_205, day_minutes=DAY)
    end = START + timedelta(minutes=14 * DAY)
    alone = compute_account_rotation_draw(str(derivative), START, end, duckdb.connect(), draw_index=3, **kwargs)
    for earlier in (0, 1, 2):
        compute_account_rotation_draw(str(derivative), START, end, connection, draw_index=earlier, **kwargs)
    after = compute_account_rotation_draw(str(derivative), START, end, connection, draw_index=3, **kwargs)
    assert alone == after


def test_out_of_order_batched_and_exception_interrupted_runs_match_uninterrupted(
    tmp_path: Path, derivative: Path, reference_run: Path
) -> None:
    run_directory = tmp_path / "interrupted"

    def fail_on_draw_two(stage: str, draw_index: int) -> None:
        if stage == "files_written" and draw_index == 2:
            raise RuntimeError("injected failure after files were written but before validation/marker")

    first = run_checkpointed_rotation(_config(derivative), run_directory, target_draws=4, draw_order=[3, 1, 0, 2], max_new_draws=1)
    assert first["state"] == "stopped_resumable" and first["remaining_draws"] == [0, 1, 2]
    with pytest.raises(RuntimeError, match="injected failure"):
        run_checkpointed_rotation(_config(derivative), run_directory, target_draws=4, draw_order=[1, 2, 0, 3], fault_hook=fail_on_draw_two)
    paths = RunPaths(run_directory)
    status = json.loads(paths.status.read_text())
    assert status["state"] == "failed" and status["current_draw"]["draw_index"] == 2
    report = json.loads((paths.failures / status["failure_report"]).read_text())
    assert report["exception_type"] == "RuntimeError" and "injected failure" in "".join(report["traceback"])
    assert sorted(report["completed_draws"]) == [1, 3]
    assert any(entry.name.startswith(".draw_000002") for entry in paths.draws.iterdir())
    assert not paths.draw_directory(2).exists()

    final = run_checkpointed_rotation(_config(derivative), run_directory, target_draws=4)
    assert final["state"] == "completed"
    assert any("incomplete temporary" in event for event in paths.events.read_text().splitlines())
    _assert_same_draws(reference_run, run_directory, 4)


def test_parent_sigkill_before_rename_leaves_no_false_completion_and_resumes(
    tmp_path: Path, derivative: Path, reference_run: Path
) -> None:
    run_directory = tmp_path / "killed"
    child = _subprocess_runner(tmp_path, derivative, run_directory, {"stage": "marker_written", "draw": 1, "action": "sigkill"})
    assert child.returncode == -signal.SIGKILL
    paths = RunPaths(run_directory)
    status = json.loads(paths.status.read_text())
    assert status["state"] == "running" and status["current_draw"]["draw_index"] == 1
    assert read_run_status(run_directory)["recorded_pid_alive"] is False
    assert not paths.draw_directory(1).exists()  # marker existed only inside the temporary directory
    assert "session" in paths.crash_log.read_text()
    result = run_checkpointed_rotation(_config(derivative), run_directory, target_draws=4)
    assert result["state"] == "completed"
    _assert_same_draws(reference_run, run_directory, 4)


def test_sigkill_after_commit_keeps_committed_draw(tmp_path: Path, derivative: Path, reference_run: Path) -> None:
    run_directory = tmp_path / "killed-after-commit"
    child = _subprocess_runner(tmp_path, derivative, run_directory, {"stage": "committed", "draw": 1, "action": "sigkill"})
    assert child.returncode == -signal.SIGKILL
    identity = json.loads(RunPaths(run_directory).identity.read_text())
    validate_draw_checkpoint(RunPaths(run_directory), 1, identity)
    result = run_checkpointed_rotation(_config(derivative), run_directory, target_draws=4)
    assert result["state"] == "completed"
    events = [json.loads(line) for line in RunPaths(run_directory).events.read_text().splitlines()]
    recomputed = [event["draw_index"] for event in events if event["event"] == "draw_completed"]
    # Draw 1 was committed just before SIGKILL (so its event was never logged)
    # and the resumed session reused it rather than recomputing it.
    assert recomputed == [0, 2, 3]
    status = json.loads(RunPaths(run_directory).status.read_text())
    assert status["resumed_valid_draws"] == [0, 1]
    _assert_same_draws(reference_run, run_directory, 4)


def test_sigterm_records_interruption_report(tmp_path: Path, derivative: Path) -> None:
    run_directory = tmp_path / "terminated"
    child = _subprocess_runner(tmp_path, derivative, run_directory, {"stage": "computed", "draw": 1, "action": "sigterm"})
    assert child.returncode != 0
    paths = RunPaths(run_directory)
    status = json.loads(paths.status.read_text())
    assert status["state"] == "interrupted"
    report = json.loads((paths.failures / status["failure_report"]).read_text())
    assert report["exception_type"] == "TerminationRequested" and "SIGTERM" in report["exception"]


def test_hard_per_draw_watchdog_exits_stuck_draw_and_dumps_tracebacks(
    tmp_path: Path, derivative: Path, reference_run: Path
) -> None:
    run_directory = tmp_path / "stuck"
    child = _subprocess_runner(
        tmp_path, derivative, run_directory, {"stage": "computed", "draw": 2, "action": "hang"},
        per_draw_hard_timeout_seconds=1.0,
    )
    assert child.returncode == 1
    paths = RunPaths(run_directory)
    crash_log = paths.crash_log.read_text()
    assert "Timeout" in crash_log and "fault" in crash_log  # traceback points into the hanging hook
    status = json.loads(paths.status.read_text())
    assert status["state"] == "running" and status["current_draw"]["draw_index"] == 2
    assert not paths.failures.exists()  # documented limitation: _exit bypasses Python failure recording
    assert run_checkpointed_rotation(_config(derivative), run_directory, target_draws=4)["state"] == "completed"
    _assert_same_draws(reference_run, run_directory, 4)


# ---------------------------------------------------------------------------
# Checkpoint integrity
# ---------------------------------------------------------------------------


def test_corrupted_truncated_tampered_and_markerless_checkpoints_are_rejected(
    tmp_path: Path, derivative: Path, reference_run: Path
) -> None:
    import shutil

    run_directory = tmp_path / "corrupted"
    shutil.copytree(reference_run, run_directory)
    paths = RunPaths(run_directory)
    identity = json.loads(paths.identity.read_text())

    # Draw 0: flipped bytes in the vector file.
    vector_path = paths.draw_directory(0) / VECTOR_FILE
    data = bytearray(vector_path.read_bytes())
    data[len(data) // 2] ^= 0xFF
    vector_path.write_bytes(bytes(data))
    # Draw 1: truncated statistics file (an interrupted write).
    statistics_path = paths.draw_directory(1) / STATISTICS_FILE
    statistics_path.write_bytes(statistics_path.read_bytes()[:20])
    # Draw 2: a well-formed file with a wrong statistic whose checksum is re-recorded.
    tampered_path = paths.draw_directory(2) / STATISTICS_FILE
    table = pq.read_table(tampered_path).to_pydict()
    table["input_tokens_p99"][0] += 1.0
    pq.write_table(pa.table(table, schema=pq.read_schema(tampered_path)), tampered_path, compression="zstd")
    marker_path = paths.draw_directory(2) / DRAW_MARKER_FILE
    marker = json.loads(marker_path.read_text())
    marker["files"][STATISTICS_FILE] = {"sha256": sha256_file(tampered_path), "size_bytes": tampered_path.stat().st_size}
    atomic_write_json(marker_path, marker)
    # Draw 3: files present but completion marker missing.
    (paths.draw_directory(3) / DRAW_MARKER_FILE).unlink()

    for draw_index, message in ((0, "checksum"), (1, "checksum"), (2, "recomputed"), (3, "marker is missing")):
        with pytest.raises(CheckpointValidationError, match=message):
            validate_draw_checkpoint(paths, draw_index, identity)
    verified = read_run_status(run_directory, verify=True)
    assert verified["verified_valid_draws"] == []
    assert verified["run_complete_verified"] is True  # manifest untouched, but draws themselves fail

    result = run_checkpointed_rotation(_config(derivative), run_directory, target_draws=4)
    assert result["state"] == "completed"
    assert len(list(paths.quarantine.iterdir())) == 4
    _assert_same_draws(reference_run, run_directory, 4)


def test_status_reader_detects_tampered_completion_manifest(reference_run: Path) -> None:
    paths = RunPaths(reference_run)
    assert read_run_status(reference_run)["run_complete_verified"] is True
    manifest = json.loads(paths.manifest.read_text())
    manifest["validated_draws"] = 99
    paths.manifest.write_text(json.dumps(manifest))
    assert read_run_status(reference_run)["run_complete_verified"] is False


# ---------------------------------------------------------------------------
# Run identity verification
# ---------------------------------------------------------------------------


def test_resume_rejects_changed_seed(derivative: Path, reference_run: Path) -> None:
    with pytest.raises(IncompatibleRunError, match="seed_configuration.master_seed"):
        run_checkpointed_rotation(_config(derivative, master_seed=1), reference_run, target_draws=4)


def test_resume_rejects_changed_input_derivative_and_account_order(tmp_path: Path, derivative: Path, reference_run: Path) -> None:
    _write_derivative(derivative, accounts=14)
    with pytest.raises(IncompatibleRunError) as error:
        run_checkpointed_rotation(_config(derivative), reference_run, target_draws=4)
    assert "input_derivative.sha256" in str(error.value) and "account_ordering" in str(error.value)


def test_resume_rejects_expected_checksum_mismatch(derivative: Path, tmp_path: Path) -> None:
    with pytest.raises(IncompatibleRunError, match="approved provenance"):
        run_checkpointed_rotation(_config(derivative, expected_derivative_sha256="0" * 64), tmp_path / "new", target_draws=1)


def test_resume_rejects_changed_implementation_fingerprint_or_schema(derivative: Path, reference_run: Path) -> None:
    paths = RunPaths(reference_run)
    original = paths.identity.read_text()
    identity = json.loads(original)
    identity["implementation"]["fingerprint_sha256"] = "f" * 64
    identity["output_schema"]["vectors"] = "different"
    atomic_write_json(paths.identity, identity)
    with pytest.raises(IncompatibleRunError) as error:
        run_checkpointed_rotation(_config(derivative), reference_run, target_draws=4)
    assert "implementation.fingerprint_sha256" in str(error.value) and "output_schema.vectors" in str(error.value)
    paths.identity.write_text(original)


def test_checkpoint_from_another_run_identity_is_rejected_not_combined(
    tmp_path: Path, derivative: Path, reference_run: Path
) -> None:
    import shutil

    other = tmp_path / "other-seed"
    run_checkpointed_rotation(_config(derivative, master_seed=99), other, target_draws=1)
    target = RunPaths(reference_run).draw_directory(0)
    shutil.rmtree(target)
    shutil.copytree(RunPaths(other).draw_directory(0), target)
    with pytest.raises(IncompatibleRunError, match="belongs to run identity"):
        run_checkpointed_rotation(_config(derivative), reference_run, target_draws=4)


def test_orphan_checkpoints_without_identity_are_not_adopted(tmp_path: Path, derivative: Path, reference_run: Path) -> None:
    RunPaths(reference_run).identity.unlink()
    with pytest.raises(IncompatibleRunError, match="without a run identity"):
        run_checkpointed_rotation(_config(derivative), reference_run, target_draws=4)


def test_concurrent_session_is_refused(derivative: Path, reference_run: Path) -> None:
    handle = _acquire_lock(RunPaths(reference_run))
    try:
        assert read_run_status(reference_run)["session_lock_held"] is True
        with pytest.raises(RunLockedError):
            run_checkpointed_rotation(_config(derivative), reference_run, target_draws=4)
    finally:
        handle.close()


# ---------------------------------------------------------------------------
# Large payloads and telemetry
# ---------------------------------------------------------------------------


def test_full_length_window_payload_and_telemetry_labels(tmp_path: Path) -> None:
    derivative = _write_derivative(tmp_path / "full-length.parquet", accounts=400, day_minutes=1_440)
    run_directory = tmp_path / "full-length"
    result = run_checkpointed_rotation(_config(derivative, day_minutes=1_440), run_directory, target_draws=2)
    assert result["state"] == "completed"
    paths = RunPaths(run_directory)
    for draw_index in range(2):
        vectors, statistics, _, _ = _draw_tables(run_directory, draw_index)
        assert vectors.num_rows == 4 * 20_160 + 2 * 10_080
        assert statistics.num_rows == 6
        diagnostics = json.loads((paths.draw_directory(draw_index) / "diagnostics.json").read_text())
        assert diagnostics["measured_peak_rss_bytes_lifetime_to_date"] > 0
        assert diagnostics["sampled_peak_rss_bytes"] > 0 and diagnostics["sample_count"] >= 1
        assert "can miss short spikes" in diagnostics["telemetry_notes"]["sampled_peak_rss_bytes"]
        assert "cannot interrupt a stuck draw" in diagnostics["telemetry_notes"]["timeouts"]
    manifest = json.loads(paths.manifest.read_text())
    assert manifest["validated_draws"] == 2
    assert manifest["session_telemetry"]["measured_peak_rss_bytes"] >= manifest["session_telemetry"]["sampled_peak_rss_bytes"] * 0.5


def test_extending_target_reuses_existing_draws_and_rewrites_completion(derivative: Path, reference_run: Path, tmp_path: Path) -> None:
    before = {i: _draw_tables(reference_run, i)[2:] for i in range(4)}
    result = run_checkpointed_rotation(_config(derivative), reference_run, target_draws=6)
    assert result["state"] == "completed" and result["target_draws"] == 6
    assert {i: _draw_tables(reference_run, i)[2:] for i in range(4)} == before
    assert list(RunPaths(reference_run).history.glob("RUN_COMPLETE-before-*.json"))
    fresh = tmp_path / "fresh-six"
    run_checkpointed_rotation(_config(derivative), fresh, target_draws=6)
    _assert_same_draws(fresh, reference_run, 6)
