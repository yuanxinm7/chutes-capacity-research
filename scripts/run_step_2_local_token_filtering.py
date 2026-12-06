"""Build approved local token-filtering derivatives from the immutable source."""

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
import pyarrow.parquet as pq

from src.dataset_catalog import aggregate_filtered_token_scenarios


WORKSPACE = Path(__file__).resolve().parents[1]
PLAN_PATH = WORKSPACE / "plans" / "step_2_token_filtering_plan.json"
OUTPUT_DIRECTORY = WORKSPACE / "outputs"
MANIFEST_PATH = OUTPUT_DIRECTORY / "step_2_deepseek_v3_0324_filtered_token_scenarios_run.json"
TIMEOUT_SECONDS = 60 * 60


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1_048_576), b""):
            digest.update(block)
    return digest.hexdigest()


def directory_size(path: Path) -> int:
    return sum(entry.stat().st_size for entry in path.rglob("*") if entry.is_file())


def normalize(value: Any) -> Any:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, dict):
        return {str(key): normalize(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [normalize(item) for item in value]
    return value


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value)


def artifact_details(path: Path) -> dict[str, Any]:
    metadata = pq.read_metadata(path)
    return {
        "path": str(path),
        "size_bytes": path.stat().st_size,
        "sha256": sha256(path),
        "row_groups": metadata.num_row_groups,
        "schema": str(metadata.schema.to_arrow_schema()),
    }


def worker(temp_root_text: str, plan: dict[str, Any], result_queue: mp.Queue[dict[str, Any]]) -> None:
    """Run local DuckDB work only; the parent observes RSS and scratch usage."""
    temp_root = Path(temp_root_text)
    connection: duckdb.DuckDBPyConnection | None = None
    try:
        source_path = WORKSPACE / plan["source_artifact"]
        if sha256(source_path) != plan["source_sha256"]:
            raise RuntimeError("immutable source checksum did not match the approved plan")
        connection = duckdb.connect()
        connection.execute("SET threads = 1")
        connection.execute(f"SET memory_limit = '{plan['duckdb_memory_limit']}'")
        connection.execute(f"SET max_temp_directory_size = '{plan['temporary_disk_limit']}'")
        connection.execute("SET temp_directory = ?", [str(temp_root / "duckdb-temp")])
        started = time.monotonic()
        result = aggregate_filtered_token_scenarios(
            str(source_path),
            plan["chute_id"],
            parse_timestamp(plan["window_start_inclusive"]),
            parse_timestamp(plan["window_end_exclusive"]),
            int(plan["rehash_round"]),
            plan["scenario_input_caps"],
            OUTPUT_DIRECTORY,
            connection,
        )
        elapsed = time.monotonic() - started
        offered_detail = artifact_details(result.offered_demand_path)
        scenarios = []
        for scenario in result.scenarios:
            scenarios.append(
                {
                    "scenario_id": scenario.scenario_id,
                    "input_token_cap": scenario.input_token_cap,
                    "artifact": artifact_details(scenario.output_path),
                    "metrics": normalize(scenario.metrics),
                }
            )
        result_queue.put(
            {
                "ok": True,
                "source_sha256_rechecked": sha256(source_path),
                "source_metrics": normalize(result.source_metrics),
                "offered_demand_artifact": offered_detail,
                "scenarios": scenarios,
                "execution_seconds": elapsed,
                "duckdb_settings": connection.execute(
                    "SELECT current_setting('threads'), current_setting('memory_limit'), "
                    "current_setting('max_temp_directory_size'), current_setting('temp_directory')"
                ).fetchone(),
            }
        )
    except BaseException as error:
        result_queue.put({"ok": False, "error": repr(error), "preserved_temp_root": str(temp_root)})
    finally:
        if connection is not None:
            connection.close()


def run_supervised(temp_root: Path, plan: dict[str, Any]) -> dict[str, Any]:
    result_queue: mp.Queue[dict[str, Any]] = mp.Queue()
    process = mp.Process(target=worker, args=(str(temp_root), plan, result_queue))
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
            result = result_queue.get(timeout=0.5)
        except Empty:
            pass
    process.join(30)
    if process.is_alive():
        process.terminate()
        process.join()
        timed_out = True
    if result is None:
        try:
            result = result_queue.get(timeout=1)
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
    plan = json.loads(PLAN_PATH.read_text())
    source_path = WORKSPACE / plan["source_artifact"]
    if not source_path.is_file():
        raise RuntimeError(f"approved immutable source does not exist: {source_path}")
    if MANIFEST_PATH.exists():
        raise RuntimeError(f"refusing to overwrite existing run manifest: {MANIFEST_PATH}")
    planned_outputs = [
        OUTPUT_DIRECTORY / "step_2_deepseek_v3_0324_offered_account_minute_demand.parquet",
        *[
            OUTPUT_DIRECTORY / f"step_2_deepseek_v3_0324_{scenario_id}_account_minute_tokens.parquet"
            for scenario_id in plan["scenario_input_caps"]
        ],
    ]
    existing = [str(path) for path in planned_outputs if path.exists()]
    if existing:
        raise RuntimeError(f"refusing to overwrite derivative artifacts: {existing}")
    temp_root = Path("/private/tmp") / f"chutes-token-filtering-{int(time.time())}"
    temp_root.mkdir()
    result = run_supervised(temp_root, plan)
    if not result.get("ok"):
        print(json.dumps(normalize(result), indent=2, sort_keys=True))
        return 1
    manifest = {
        "kind": "local_request_level_token_filtering_derivatives",
        "immutable_source": {
            "path": str(source_path),
            "approved_sha256": plan["source_sha256"],
            "sha256_rechecked": result["source_sha256_rechecked"],
        },
        "plan_path": str(PLAN_PATH),
        "plan_sha256": sha256(PLAN_PATH),
        "plan": plan,
        "result": result,
        "limitations": [
            "No remote trace access occurred during this local derivation.",
            "Token values are neither clipped nor imputed; source rows excluded from a recorded-token scenario remain represented in offered-demand metrics.",
            "ct nulls are preserved as unknown rather than interpreted as zero caching.",
        ],
    }
    MANIFEST_PATH.write_text(json.dumps(normalize(manifest), indent=2, sort_keys=True) + "\n")
    print(json.dumps(normalize({"ok": True, "manifest": str(MANIFEST_PATH), "result": result}), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
