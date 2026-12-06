"""Preserve the complete approved Step 2 request-level source relation once."""

from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
import json
import multiprocessing as mp
from pathlib import Path
from queue import Empty
import shutil
import sys
import time
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq


WORKSPACE = Path(__file__).resolve().parents[1]
PLAN_PATH = WORKSPACE / "plans" / "step_2_full_request_extract_plan.json"
TIMEOUT_SECONDS = 30 * 60
MEMORY_LIMIT = "2GB"
TEMP_LIMIT = "30GB"
ARTIFACT_NAME = "step_2_deepseek_v3_0324_request_level_source.parquet"
MANIFEST_NAME = "step_2_deepseek_v3_0324_request_level_source_run.json"
PROFILE_NAME = "step_2_deepseek_v3_0324_request_level_source_profile.json"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for block in iter(lambda: file.read(1_048_576), b""):
            digest.update(block)
    return digest.hexdigest()


def directory_size(path: Path) -> int:
    return sum(entry.stat().st_size for entry in path.rglob("*") if entry.is_file())


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value)


def collect_http_logs(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    try:
        cursor = connection.execute("SELECT * FROM duckdb_logs_parsed('HTTP')")
        columns = [description[0] for description in cursor.description]
        return {"available": True, "entries": [dict(zip(columns, row)) for row in cursor.fetchall()]}
    except Exception as error:
        return {"available": False, "error": repr(error)}


def normalize(value: Any) -> Any:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, dict):
        return {str(key): normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(item) for item in value]
    return value


def projected_columns(plan: dict[str, Any]) -> list[str]:
    columns = plan["projected_columns"]
    if len(columns) != 12 or len(set(columns)) != 12:
        raise ValueError("full-extract plan must contain exactly 12 unique projected columns")
    return columns


def schema_names(path: Path) -> list[str]:
    return pq.read_metadata(path).schema.to_arrow_schema().names


def artifact_validation(
    connection: duckdb.DuckDBPyConnection,
    artifact_path: Path,
    plan: dict[str, Any],
) -> dict[str, Any]:
    columns = projected_columns(plan)
    if schema_names(artifact_path) != columns:
        raise RuntimeError("artifact schema names do not match the locked projected-column order")
    row = connection.execute(
        f"""
        SELECT
            count(*) AS request_count,
            count(DISTINCT user_id) FILTER (WHERE user_id IS NOT NULL AND trim(user_id) <> '') AS distinct_valid_accounts,
            min(started_at) AS minimum_started_at,
            max(started_at) AS maximum_started_at,
            count(*) FILTER (WHERE chute_id <> ?) AS unexpected_chute_rows,
            count(*) FILTER (WHERE rehash_round <> ?) AS unexpected_round_rows,
            count(*) FILTER (WHERE started_at < ? OR started_at >= ?) AS outside_window_rows,
            count(*) FILTER (WHERE user_id IS NULL OR trim(user_id) = '') AS invalid_account_rows,
            count(*) FILTER (WHERE it IS NULL) AS null_input_rows,
            count(*) FILTER (WHERE ot IS NULL) AS null_output_rows,
            count(*) FILTER (WHERE ct IS NULL) AS null_cached_rows
        FROM read_parquet({sql_literal(str(artifact_path))})
        """,
        [
            plan["chute_id"],
            plan["rehash_round"],
            parse_timestamp(plan["window_start_inclusive"]),
            parse_timestamp(plan["window_end_exclusive"]),
        ],
    ).fetchone()
    labels = [
        "request_count",
        "distinct_valid_accounts",
        "minimum_started_at",
        "maximum_started_at",
        "unexpected_chute_rows",
        "unexpected_round_rows",
        "outside_window_rows",
        "invalid_account_rows",
        "null_input_rows",
        "null_output_rows",
        "null_cached_rows",
    ]
    result = dict(zip(labels, row))
    if result["request_count"] != plan["expected_scoped_requests"]:
        raise RuntimeError(
            f"expected {plan['expected_scoped_requests']} scoped requests, got {result['request_count']}"
        )
    if result["distinct_valid_accounts"] != plan["expected_distinct_valid_accounts"]:
        raise RuntimeError(
            "expected "
            f"{plan['expected_distinct_valid_accounts']} distinct valid accounts, "
            f"got {result['distinct_valid_accounts']}"
        )
    if any(result[key] for key in ("unexpected_chute_rows", "unexpected_round_rows", "outside_window_rows")):
        raise RuntimeError("artifact includes rows outside locked chute, round, or window")
    return normalize(result)


def worker(
    temp_root_text: str,
    shard_paths: list[str],
    plan: dict[str, Any],
    result_queue: mp.Queue[dict[str, Any]],
    diagnostic_payload_bytes: int = 0,
) -> None:
    temp_root = Path(temp_root_text)
    artifact_path = temp_root / "request_level_source.parquet"
    profile_path = temp_root / "request_level_source_profile.json"
    connection: duckdb.DuckDBPyConnection | None = None
    try:
        columns = projected_columns(plan)
        paths_sql = "[" + ", ".join(sql_literal(path) for path in shard_paths) + "]"
        column_sql = ", ".join(columns)
        connection = duckdb.connect()
        connection.execute("LOAD httpfs")
        connection.execute("SET threads = 1")
        connection.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
        connection.execute(f"SET max_temp_directory_size = '{TEMP_LIMIT}'")
        connection.execute(f"SET temp_directory = {sql_literal(str(temp_root / 'duckdb-temp'))}")
        connection.execute("SET enable_http_metadata_cache = false")
        connection.execute("CALL enable_logging('HTTP')")
        connection.execute("PRAGMA enable_profiling='json'")
        connection.execute(f"PRAGMA profiling_output={sql_literal(str(profile_path))}")
        started = time.monotonic()
        connection.execute(
            f"""
            COPY (
                SELECT {column_sql}
                FROM read_parquet({paths_sql})
                WHERE chute_id = ?
                  AND rehash_round = ?
                  AND started_at >= ?
                  AND started_at < ?
            ) TO {sql_literal(str(artifact_path))} (FORMAT PARQUET, COMPRESSION ZSTD)
            """,
            [
                plan["chute_id"],
                plan["rehash_round"],
                parse_timestamp(plan["window_start_inclusive"]),
                parse_timestamp(plan["window_end_exclusive"]),
            ],
        )
        extraction_elapsed = time.monotonic() - started
        connection.execute("PRAGMA disable_profiling")
        if not profile_path.exists():
            raise RuntimeError("full extract completed without a saved DuckDB profile")
        validation = artifact_validation(connection, artifact_path, plan)
        metadata = pq.read_metadata(artifact_path)
        payload: dict[str, Any] = {
            "ok": True,
            "extraction_elapsed_seconds": extraction_elapsed,
            "artifact": {
                "temporary_path": str(artifact_path),
                "size_bytes": artifact_path.stat().st_size,
                "sha256": sha256(artifact_path),
                "row_group_count": metadata.num_row_groups,
                "schema": str(metadata.schema.to_arrow_schema()),
                "schema_names": metadata.schema.to_arrow_schema().names,
                "validation": validation,
            },
            "profile": json.loads(profile_path.read_text()),
            "http_logs": collect_http_logs(connection),
            "settings": connection.execute(
                "SELECT current_setting('threads'), current_setting('memory_limit'), "
                "current_setting('max_temp_directory_size'), current_setting('temp_directory')"
            ).fetchone(),
        }
        if diagnostic_payload_bytes:
            payload["preflight_diagnostic_payload"] = "x" * diagnostic_payload_bytes
        result_queue.put(normalize(payload))
    except BaseException as error:
        result_queue.put({"ok": False, "error": repr(error)})
    finally:
        if connection is not None:
            connection.close()


def local_plan() -> dict[str, Any]:
    return {
        "dataset_repository": "synthetic/local",
        "dataset_revision": "synthetic",
        "chute_id": "synthetic-chute",
        "rehash_round": 1,
        "window_start_inclusive": "1970-01-29 00:00:00",
        "window_end_exclusive": "1970-01-30 00:00:00",
        "source_shards": ["synthetic.parquet"],
        "projected_columns": [
            "invocation_id", "function_name", "chute_id", "user_id", "rehash_round", "instance_id",
            "started_at", "completed_at", "it", "ot", "ct", "ttft",
        ],
        "expected_scoped_requests": 5,
        "expected_distinct_valid_accounts": 3,
        "transfer_review_warning_bytes": 2_700_000_000,
    }


def write_local_fixture(path: Path) -> None:
    start = datetime(1970, 1, 29)
    pq.write_table(
        pa.table(
            {
                "invocation_id": pa.array([1, 2, 3, 4, 5, 6, 7], type=pa.int64()),
                "function_name": ["chat", "chat", "chat_stream", "chat", "chat", "chat", "chat"],
                "chute_id": ["synthetic-chute"] * 5 + ["other", "synthetic-chute"],
                "user_id": ["a", "b", "c", "", "a", "other", "late"],
                "rehash_round": pa.array([1, 1, 1, 1, 1, 1, 2], type=pa.int32()),
                "instance_id": ["i1", "i1", "i2", "i2", "i3", "i4", "i5"],
                "started_at": pa.array([start + timedelta(minutes=index) for index in range(7)], type=pa.timestamp("us")),
                "completed_at": pa.array([start + timedelta(minutes=index, seconds=1) if index != 2 else None for index in range(7)], type=pa.timestamp("us")),
                "it": pa.array([100.0, 20.0, None, 5.0, 6.0, 9.0, 10.0], type=pa.float32()),
                "ot": pa.array([1.0, 2.0, None, 1.0, 2.0, 9.0, 10.0], type=pa.float32()),
                "ct": pa.array([None] * 7, type=pa.float32()),
                "ttft": pa.array([0.1, 0.2, None, 0.3, 0.4, 0.5, 0.6], type=pa.float32()),
            }
        ),
        path,
    )


def run_supervised(temp_root: Path, shard_paths: list[str], plan: dict[str, Any], payload_bytes: int) -> dict[str, Any]:
    result_queue: mp.Queue[dict[str, Any]] = mp.Queue()
    process = mp.Process(target=worker, args=(str(temp_root), shard_paths, plan, result_queue, payload_bytes))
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
            result = result_queue.get(timeout=0.25)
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
            result = {"ok": False, "error": "worker produced no result"}
    result["supervisor"] = {
        "elapsed_seconds": time.monotonic() - started,
        "peak_rss_bytes": peak_rss,
        "peak_temp_bytes": max(peak_temp_bytes, directory_size(temp_root)),
        "timed_out": timed_out,
        "exit_code": process.exitcode,
        "memory_limit": MEMORY_LIMIT,
        "temporary_disk_limit": TEMP_LIMIT,
    }
    return result


def validate_targeted_subset(full_artifact: Path, targeted_artifact: Path) -> dict[str, int]:
    """Verify each preserved targeted source row is present in the full local extract."""
    connection = duckdb.connect()
    try:
        row = connection.execute(
            f"""
            SELECT
                count(*) AS targeted_rows,
                count(*) FILTER (WHERE full.invocation_id IS NULL) AS missing_rows
            FROM read_parquet({sql_literal(str(targeted_artifact))}) AS targeted
            LEFT JOIN read_parquet({sql_literal(str(full_artifact))}) AS full
              ON targeted.invocation_id = full.invocation_id
            """
        ).fetchone()
        result = {"targeted_rows": row[0], "missing_rows": row[1]}
        if result["missing_rows"]:
            raise RuntimeError("preserved targeted rows are absent from the full extract")
        return result
    finally:
        connection.close()


def write_and_validate_preflight_manifest(
    temp_root: Path,
    plan: dict[str, Any],
    result: dict[str, Any],
) -> dict[str, Any]:
    """Exercise local artifact/profile/manifest provenance without production outputs."""
    destination = temp_root / "preflight-artifacts"
    destination.mkdir()
    plan_path = destination / "preflight_plan.json"
    artifact_path = destination / ARTIFACT_NAME
    profile_path = destination / PROFILE_NAME
    manifest_path = destination / MANIFEST_NAME
    plan_path.write_text(json.dumps(plan, indent=2, sort_keys=True) + "\n")
    shutil.move(result["artifact"]["temporary_path"], artifact_path)
    shutil.move(temp_root / "request_level_source_profile.json", profile_path)
    manifest = {
        "synthetic_only": True,
        "plan_path": str(plan_path),
        "plan_sha256": sha256(plan_path),
        "artifact": {
            **result["artifact"],
            "path": str(artifact_path),
            "profile_path": str(profile_path),
        },
    }
    manifest_path.write_text(json.dumps(normalize(manifest), indent=2, sort_keys=True) + "\n")
    read_back = json.loads(manifest_path.read_text())
    if (
        read_back["plan_sha256"] != sha256(plan_path)
        or read_back["artifact"]["sha256"] != sha256(artifact_path)
        or not profile_path.is_file()
    ):
        raise RuntimeError("synthetic preflight manifest/provenance validation failed")
    return {
        "manifest_path": str(manifest_path),
        "manifest_sha256": sha256(manifest_path),
        "artifact_sha256_rechecked": sha256(artifact_path),
        "plan_sha256_rechecked": sha256(plan_path),
        "profile_exists": profile_path.is_file(),
    }


def main() -> int:
    local_preflight = "--local-preflight" in sys.argv[1:]
    temp_root = Path("/private/tmp") / f"chutes-full-extract-{int(time.time())}"
    temp_root.mkdir()
    try:
        if local_preflight:
            fixture = temp_root / "synthetic.parquet"
            write_local_fixture(fixture)
            plan = local_plan()
            shard_paths = [str(fixture)]
            payload_bytes = 16 * 1_024 * 1_024
        else:
            plan = json.loads(PLAN_PATH.read_text())
            projected_columns(plan)
            base = f"https://huggingface.co/datasets/{plan['dataset_repository']}/resolve/{plan['dataset_revision']}/data/trace"
            shard_paths = [f"{base}/{Path(item).name}?download=true" for item in plan["source_shards"]]
            payload_bytes = 0

        result = run_supervised(temp_root, shard_paths, plan, payload_bytes)
        preflight_payload = result.pop("preflight_diagnostic_payload", "")
        if not result.get("ok"):
            print(json.dumps({**result, "preserved_temp_root": str(temp_root)}, indent=2, sort_keys=True, default=str))
            return 1
        if local_preflight:
            validation = result["artifact"]["validation"]
            if len(preflight_payload) != payload_bytes or validation["request_count"] != 5:
                raise RuntimeError("synthetic full-extract preflight validation failed")
            result["preflight_artifacts"] = write_and_validate_preflight_manifest(temp_root, plan, result)
            print(json.dumps({"ok": True, "synthetic_only": True, "queue_payload_bytes_received": len(preflight_payload), "result": result}, indent=2, sort_keys=True, default=str))
            return 0

        outputs = WORKSPACE / "outputs"
        outputs.mkdir(exist_ok=True)
        final_artifact = outputs / ARTIFACT_NAME
        final_manifest = outputs / MANIFEST_NAME
        final_profile = outputs / PROFILE_NAME
        if any(path.exists() for path in (final_artifact, final_manifest, final_profile)):
            raise RuntimeError("full-extract output path already exists; refusing to overwrite it")
        shutil.move(result["artifact"]["temporary_path"], final_artifact)
        profile_path = temp_root / "request_level_source_profile.json"
        shutil.move(profile_path, final_profile)
        targeted_artifact = outputs / "step_2_targeted_request_extract.parquet"
        targeted_validation = validate_targeted_subset(final_artifact, targeted_artifact)
        result.update(
            {
                "dataset_repository": plan["dataset_repository"],
                "dataset_revision": plan["dataset_revision"],
                "plan_path": str(PLAN_PATH),
                "plan_sha256": sha256(PLAN_PATH),
                "targeted_extract_validation": targeted_validation,
                "artifact": {**result["artifact"], "path": str(final_artifact), "profile_path": str(final_profile)},
            }
        )
        final_manifest.write_text(json.dumps(normalize(result), indent=2, sort_keys=True) + "\n")
        print(json.dumps(normalize(result), indent=2, sort_keys=True))
        return 0
    finally:
        # A successful synthetic preflight is disposable. A remote failure retains
        # the temporary files for recovery; a successful remote run moves its files.
        if local_preflight:
            shutil.rmtree(temp_root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
