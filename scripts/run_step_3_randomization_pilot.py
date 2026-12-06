"""Run the approved five-draw local pilot for four account-rotation experiments.

This script reads only the approved primary account-minute derivative.  It does
not access the request-level source or remote trace shards.  The child writes
aggregate-minute vectors and a small draw-statistics table before returning a
small queue message to the supervising parent.
"""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime
import hashlib
import json
import multiprocessing as mp
from pathlib import Path
from queue import Empty
import sys
import time
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from src.dataset_catalog import AccountRotationRun, run_account_rotation_draws


WORKSPACE = Path(__file__).resolve().parents[1]
OUTPUT_DIRECTORY = WORKSPACE / "outputs"
DERIVATIVE_PATH = OUTPUT_DIRECTORY / "step_2_deepseek_v3_0324_primary_cap_131072_account_minute_tokens.parquet"
VECTOR_PATH = OUTPUT_DIRECTORY / "step_3_randomization_pilot_minute_vectors.parquet"
STATS_PATH = OUTPUT_DIRECTORY / "step_3_randomization_pilot_draw_statistics.parquet"
MANIFEST_PATH = OUTPUT_DIRECTORY / "step_3_randomization_pilot_run.json"
EXPECTED_SHA256 = "5fe7a63403b901ad87329483390bda627212abedfc08691b7d3e323d0e746e91"
WINDOW_START = datetime(1970, 1, 29)
WINDOW_END = datetime(1970, 2, 12)
MASTER_SEED = 20_261_205
DRAW_COUNT = 5
TIMEOUT_SECONDS = 60 * 60
TEMPORARY_DISK_LIMIT = "30GB"
MEMORY_LIMIT = "2GB"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1_048_576), b""):
            digest.update(block)
    return digest.hexdigest()


def directory_size(path: Path) -> int:
    return sum(entry.stat().st_size for entry in path.rglob("*") if entry.is_file())


def artifact_details(path: Path) -> dict[str, Any]:
    metadata = pq.read_metadata(path)
    return {
        "path": str(path),
        "size_bytes": path.stat().st_size,
        "sha256": sha256(path),
        "row_groups": metadata.num_row_groups,
        "schema": str(metadata.schema.to_arrow_schema()),
    }


def file_details(path: Path) -> dict[str, Any]:
    return {"path": str(path), "size_bytes": path.stat().st_size, "sha256": sha256(path)}


def _vectors_table(result: AccountRotationRun) -> pa.Table:
    experiment: list[str] = []
    draw_index: list[int] = []
    period: list[str] = []
    minute_start: list[datetime] = []
    request_count: list[int] = []
    input_tokens: list[float] = []
    output_tokens: list[float] = []
    for draw in result.draws:
        count = len(draw.vector.minute_starts)
        experiment.extend([draw.experiment] * count)
        draw_index.extend([draw.draw_index] * count)
        period.extend([draw.period] * count)
        minute_start.extend(draw.vector.minute_starts)
        request_count.extend(draw.vector.request_counts)
        input_tokens.extend(draw.vector.input_tokens)
        output_tokens.extend(draw.vector.output_tokens)
    return pa.table(
        {
            "experiment": pa.array(experiment, type=pa.string()),
            "draw_index": pa.array(draw_index, type=pa.int32()),
            "period": pa.array(period, type=pa.string()),
            "minute_start": pa.array(minute_start, type=pa.timestamp("us")),
            "request_count": pa.array(request_count, type=pa.int64()),
            "it_tokens_sum": pa.array(input_tokens, type=pa.float64()),
            "ot_tokens_sum": pa.array(output_tokens, type=pa.float64()),
        }
    )


def _statistics_table(result: AccountRotationRun) -> pa.Table:
    fields = sorted(next(iter(result.draws)).metrics)
    columns: dict[str, Any] = {
        "experiment": pa.array([draw.experiment for draw in result.draws], type=pa.string()),
        "draw_index": pa.array([draw.draw_index for draw in result.draws], type=pa.int32()),
        "period": pa.array([draw.period for draw in result.draws], type=pa.string()),
    }
    for field in fields:
        values = [draw.metrics[field] for draw in result.draws]
        if all(isinstance(value, int) for value in values):
            columns[field] = pa.array(values, type=pa.int64())
        else:
            columns[field] = pa.array(values, type=pa.float64())
    return pa.table(columns)


def _verify_written_artifacts(result: AccountRotationRun) -> None:
    vectors = pq.read_table(VECTOR_PATH)
    statistics = pq.read_table(STATS_PATH)
    expected_vector_rows = sum(len(draw.vector.minute_starts) for draw in result.draws)
    if vectors.num_rows != expected_vector_rows or statistics.num_rows != len(result.draws):
        raise RuntimeError("pilot artifacts did not read back with their expected row counts")
    expected_names = {
        "experiment", "draw_index", "period", "minute_start", "request_count", "it_tokens_sum", "ot_tokens_sum"
    }
    if set(vectors.column_names) != expected_names:
        raise RuntimeError("pilot vector schema did not match the approved aggregate-minute shape")
    full_rows = [draw for draw in result.draws if draw.period == "full"]
    for draw in full_rows:
        if draw.metrics["request_count_total"] != result.derivative_summary.request_count:
            raise RuntimeError("pilot request conservation failed")
        if draw.metrics["input_tokens_total"] != result.derivative_summary.input_tokens:
            raise RuntimeError("pilot input-token conservation failed")
        if draw.metrics["output_tokens_total"] != result.derivative_summary.output_tokens:
            raise RuntimeError("pilot output-token conservation failed")


def _normalize(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _normalize(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_normalize(item) for item in value]
    return value


def worker(temp_root_text: str, queue: mp.Queue[dict[str, Any]]) -> None:
    """Create complete pilot artifacts locally and send only small metadata back."""
    temp_root = Path(temp_root_text)
    connection: duckdb.DuckDBPyConnection | None = None
    try:
        if sha256(DERIVATIVE_PATH) != EXPECTED_SHA256:
            raise RuntimeError("primary derivative checksum did not match its approved provenance")
        connection = duckdb.connect()
        connection.execute("SET threads = 1")
        connection.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
        connection.execute(f"SET max_temp_directory_size = '{TEMPORARY_DISK_LIMIT}'")
        connection.execute("SET temp_directory = ?", [str(temp_root / "duckdb-temp")])
        started = time.monotonic()
        result = run_account_rotation_draws(
            str(DERIVATIVE_PATH),
            WINDOW_START,
            WINDOW_END,
            connection,
            master_seed=MASTER_SEED,
            draw_count=DRAW_COUNT,
        )
        elapsed_seconds = time.monotonic() - started
        pq.write_table(_vectors_table(result), VECTOR_PATH, compression="zstd")
        pq.write_table(_statistics_table(result), STATS_PATH, compression="zstd")
        _verify_written_artifacts(result)
        manifest = {
            "kind": "local_randomization_performance_pilot",
            "purpose": "Implementation validation and resource estimation only; not substantive inference.",
            "source": {
                "path": str(DERIVATIVE_PATH),
                "sha256": EXPECTED_SHA256,
                "provenance": "primary it <= 131072 filtered account-minute derivative",
            },
            "window": {
                "start_inclusive": WINDOW_START.isoformat(sep=" "),
                "end_exclusive": WINDOW_END.isoformat(sep=" "),
                "minutes": 20_160,
            },
            "experiments": {
                "whole_day": "per-account full-series circular offset Uniform{0,...,13} days",
                "top10_fixed": "same whole-day draw, with real-primary input-token top ten at offset zero",
                "random_minute": "whole-day offset plus independent Uniform{0,...,1439} within-day component",
                "within_week": "independent per-account whole-day rotations within each 10,080-minute half",
            },
            "rng": {
                "name": result.rng_name,
                "master_seed": result.master_seed,
                "account_order": "ascending user_id",
                "draw_count": DRAW_COUNT,
                "offset_distributions": {
                    "whole_day": "Uniform integer {0,...,13} * 1440 minutes, including zero",
                    "within_day": "Uniform integer {0,...,1439} minutes",
                    "within_week_halves": "independent Uniform integer {0,...,6} * 1440 minutes, including zero",
                },
            },
            "derivative_summary": _normalize(asdict(result.derivative_summary)),
            "top_input_accounts": list(result.top_input_accounts),
            "outputs": {
                "minute_vectors": artifact_details(VECTOR_PATH),
                "draw_statistics": artifact_details(STATS_PATH),
                "minute_vector_schema": "experiment, draw_index, period, minute_start, request_count, it_tokens_sum, ot_tokens_sum",
                "statistics_schema": str(pq.read_metadata(STATS_PATH).schema.to_arrow_schema()),
                "convergence_diagnostics": "Not evaluated in this five-draw performance pilot; retain vectors/statistics for a later approved 100-draw convergence analysis.",
            },
            "execution_seconds": elapsed_seconds,
            "duckdb_settings": connection.execute(
                "SELECT current_setting('threads'), current_setting('memory_limit'), "
                "current_setting('max_temp_directory_size'), current_setting('temp_directory')"
            ).fetchone(),
        }
        MANIFEST_PATH.write_text(json.dumps(_normalize(manifest), indent=2, sort_keys=True) + "\n")
        queue.put(
            {
                "ok": True,
                "execution_seconds": elapsed_seconds,
                "artifacts": {
                    "minute_vectors": artifact_details(VECTOR_PATH),
                    "draw_statistics": artifact_details(STATS_PATH),
                    "manifest": file_details(MANIFEST_PATH),
                },
                "derivative_summary": _normalize(asdict(result.derivative_summary)),
                "top_input_accounts": list(result.top_input_accounts),
            }
        )
    except BaseException as error:
        queue.put({"ok": False, "error": repr(error), "preserved_temp_root": str(temp_root)})
    finally:
        if connection is not None:
            connection.close()


def run_supervised(temp_root: Path) -> dict[str, Any]:
    queue: mp.Queue[dict[str, Any]] = mp.Queue()
    process = mp.Process(target=worker, args=(str(temp_root), queue))
    process.start()
    started = time.monotonic()
    peak_rss = 0
    peak_temp_bytes = 0
    result: dict[str, Any] | None = None
    timed_out = False
    while process.is_alive() and result is None:
        if time.monotonic() - started > TIMEOUT_SECONDS:
            timed_out = True
            process.terminate()
            break
        try:
            peak_rss = max(peak_rss, psutil.Process(process.pid).memory_info().rss)
        except psutil.Error:
            pass
        peak_temp_bytes = max(peak_temp_bytes, directory_size(temp_root))
        try:
            result = queue.get(timeout=0.5)
        except Empty:
            pass
    process.join(30)
    if process.is_alive():
        timed_out = True
        process.terminate()
        process.join()
    if result is None:
        try:
            result = queue.get(timeout=1)
        except Empty:
            result = {"ok": False, "error": "worker produced no result", "preserved_temp_root": str(temp_root)}
    result["supervisor"] = {
        "elapsed_seconds": time.monotonic() - started,
        "peak_rss_bytes": peak_rss,
        "peak_temp_bytes": max(peak_temp_bytes, directory_size(temp_root)),
        "timed_out": timed_out,
        "exit_code": process.exitcode,
        "parent_timeout_seconds": TIMEOUT_SECONDS,
    }
    return result


def main() -> int:
    for path in (VECTOR_PATH, STATS_PATH, MANIFEST_PATH):
        if path.exists():
            raise RuntimeError(f"refusing to overwrite existing pilot artifact: {path}")
    temp_root = Path("/private/tmp") / f"chutes-randomization-pilot-{int(time.time())}"
    temp_root.mkdir()
    result = run_supervised(temp_root)
    # The worker deliberately sends only a small result through the queue.  The
    # parent is the only process able to observe peak RSS/scratch, so persist
    # those measurements beside the completed artifacts before reporting them.
    if result.get("ok") and MANIFEST_PATH.is_file():
        manifest = json.loads(MANIFEST_PATH.read_text())
        manifest["supervisor"] = result["supervisor"]
        MANIFEST_PATH.write_text(json.dumps(_normalize(manifest), indent=2, sort_keys=True) + "\n")
    print(json.dumps(_normalize(result), indent=2, sort_keys=True))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
