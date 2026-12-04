"""Extract one predeclared, small request-level inspection sample under supervision."""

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


PLAN_PATH = Path(__file__).resolve().parents[1] / "plans" / "step_2_targeted_request_sample_plan.json"
TIMEOUT_SECONDS = 30 * 60
MEMORY_LIMIT = "2GB"
TEMP_LIMIT = "30GB"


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


def collect_http_logs(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    try:
        cursor = connection.execute("SELECT * FROM duckdb_logs_parsed('HTTP')")
        columns = [description[0] for description in cursor.description]
        return {"available": True, "entries": [dict(zip(columns, row)) for row in cursor.fetchall()]}
    except Exception as error:
        return {"available": False, "error": repr(error)}


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value)


def sample_predicate(plan: dict[str, Any]) -> tuple[str, str]:
    """Return the extraction predicate and a deterministic group-label CASE."""
    groups = plan["groups"]
    minute_groups = [
        ("high_volume_missingness", value)
        for value in groups["high_volume_missingness_full_minutes"]
    ] + [
        ("ordinary_missingness", value)
        for value in groups["ordinary_missingness_full_minutes"]
    ]
    account_groups = [
        ("largest_two", item) for item in groups["largest_two"]
    ] + [("other_large", item) for item in groups["other_large"]] + [
        ("ordinary_complete", item) for item in groups["ordinary_complete"]
    ]
    minute_conditions = [
        f"(started_at >= {sql_literal(value)}::TIMESTAMP AND started_at < {sql_literal(value)}::TIMESTAMP + INTERVAL 1 MINUTE)"
        for _, value in minute_groups
    ]
    account_conditions = [
        f"(user_id = {sql_literal(item['user_id'])} AND started_at >= {sql_literal(item['minute_start'])}::TIMESTAMP AND started_at < {sql_literal(item['minute_start'])}::TIMESTAMP + INTERVAL 1 MINUTE)"
        for _, item in account_groups
    ]
    case_lines = [
        f"WHEN started_at >= {sql_literal(value)}::TIMESTAMP AND started_at < {sql_literal(value)}::TIMESTAMP + INTERVAL 1 MINUTE THEN {sql_literal(label)}"
        for label, value in minute_groups
    ] + [
        f"WHEN user_id = {sql_literal(item['user_id'])} AND started_at >= {sql_literal(item['minute_start'])}::TIMESTAMP AND started_at < {sql_literal(item['minute_start'])}::TIMESTAMP + INTERVAL 1 MINUTE THEN {sql_literal(label)}"
        for label, item in account_groups
    ]
    return "(" + " OR ".join(minute_conditions + account_conditions) + ")", "CASE " + " ".join(case_lines) + " END"


def worker(
    temp_root_text: str,
    shard_paths: list[str],
    plan: dict[str, Any],
    result_queue: mp.Queue[dict[str, Any]],
    diagnostic_payload_bytes: int = 0,
) -> None:
    temp_root = Path(temp_root_text)
    artifact_path = temp_root / "targeted_requests.parquet"
    profile_path = temp_root / "targeted_extract_profile.json"
    connection: duckdb.DuckDBPyConnection | None = None
    try:
        predicate, group_case = sample_predicate(plan)
        paths_sql = "[" + ", ".join(sql_literal(path) for path in shard_paths) + "]"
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
            CREATE TEMP TABLE targeted_requests AS
            SELECT
                invocation_id, function_name, chute_id, user_id, rehash_round,
                instance_id, started_at, completed_at, it, ot, ct, ttft,
                {group_case} AS sample_group
            FROM read_parquet({paths_sql})
            WHERE chute_id = ?
              AND rehash_round = ?
              AND started_at >= ?
              AND started_at < ?
              AND {predicate}
            """,
            [
                plan["chute_id"],
                plan["rehash_round"],
                parse_timestamp(plan["window_start_inclusive"]),
                parse_timestamp(plan["window_end_exclusive"]),
            ],
        )
        elapsed = time.monotonic() - started
        connection.execute("PRAGMA disable_profiling")
        connection.execute(
            f"""
            COPY (
                SELECT * FROM targeted_requests
                ORDER BY started_at, invocation_id
            ) TO {sql_literal(str(artifact_path))} (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        profile = json.loads(profile_path.read_text()) if profile_path.exists() else None
        metadata = pq.read_metadata(artifact_path)
        read_back = connection.execute(
            f"SELECT count(*) FROM read_parquet({sql_literal(str(artifact_path))})"
        ).fetchone()[0]
        group_counts = connection.execute(
            "SELECT sample_group, count(*) AS request_count FROM targeted_requests GROUP BY 1 ORDER BY 1"
        ).fetchall()
        payload: dict[str, Any] = {
            "ok": True,
            "query_elapsed_seconds": elapsed,
            "artifact": {
                "temporary_path": str(artifact_path),
                "size_bytes": artifact_path.stat().st_size,
                "sha256": sha256(artifact_path),
                "row_count_read_back": read_back,
                "row_group_count": metadata.num_row_groups,
                "schema": str(metadata.schema.to_arrow_schema()),
                "group_counts": [{"sample_group": group, "request_count": count} for group, count in group_counts],
            },
            "profile": profile,
            "http_logs": collect_http_logs(connection),
            "settings": connection.execute(
                "SELECT current_setting('threads'), current_setting('memory_limit'), "
                "current_setting('max_temp_directory_size'), current_setting('temp_directory')"
            ).fetchone(),
        }
        if diagnostic_payload_bytes:
            payload["preflight_diagnostic_payload"] = "x" * diagnostic_payload_bytes
        result_queue.put(payload)
    except BaseException as error:
        result_queue.put({"ok": False, "error": repr(error)})
    finally:
        if connection is not None:
            connection.close()


def local_plan() -> dict[str, Any]:
    return {
        "chute_id": "synthetic-chute",
        "rehash_round": 1,
        "window_start_inclusive": "1970-01-29 00:00:00",
        "window_end_exclusive": "1970-01-30 00:00:00",
        "groups": {
            "largest_two": [{"user_id": "large", "minute_start": "1970-01-29 00:00:00"}],
            "other_large": [{"user_id": "other", "minute_start": "1970-01-29 00:01:00"}],
            "high_volume_missingness_full_minutes": ["1970-01-29 00:02:00"],
            "ordinary_missingness_full_minutes": ["1970-01-29 00:03:00"],
            "ordinary_complete": [{"user_id": "complete", "minute_start": "1970-01-29 00:04:00"}],
        },
    }


def write_local_fixture(path: Path) -> None:
    start = datetime(1970, 1, 29)
    pq.write_table(
        pa.table(
            {
                "invocation_id": pa.array([1, 2, 3, 4, 5, 6], type=pa.int64()),
                "function_name": ["chat", "chat", "chat_stream", "chat", "chat", "chat"],
                "chute_id": ["synthetic-chute"] * 5 + ["other"],
                "user_id": ["large", "other", "missing_a", "recorded_a", "complete", "other"],
                "rehash_round": pa.array([1, 1, 1, 1, 1, 1], type=pa.int32()),
                "instance_id": ["i1", "i1", "i2", "i2", "i3", "i4"],
                "started_at": pa.array([start + timedelta(minutes=index) for index in range(6)], type=pa.timestamp("us")),
                "completed_at": pa.array([start + timedelta(minutes=index, seconds=1) if index != 2 else None for index in range(6)], type=pa.timestamp("us")),
                "it": pa.array([100.0, 20.0, None, 5.0, 6.0, 9.0], type=pa.float32()),
                "ot": pa.array([1.0, 2.0, None, 1.0, 2.0, 9.0], type=pa.float32()),
                "ct": pa.array([None] * 6, type=pa.float32()),
                "ttft": pa.array([0.1, 0.2, None, 0.3, 0.4, 0.5], type=pa.float32()),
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


def main() -> int:
    workspace = Path(__file__).resolve().parents[1]
    local_preflight = "--local-preflight" in sys.argv[1:]
    if not PLAN_PATH.is_file() and not local_preflight:
        raise RuntimeError(f"missing predeclared sample plan: {PLAN_PATH}")
    temp_root = Path("/private/tmp") / f"chutes-targeted-inspection-{int(time.time())}"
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
            base = f"https://huggingface.co/datasets/{plan['dataset_repository']}/resolve/{plan['dataset_revision']}/data/trace"
            shard_paths = [f"{base}/{Path(item).name}?download=true" for item in plan["source_shards"]]
            payload_bytes = 0
        result = run_supervised(temp_root, shard_paths, plan, payload_bytes)
        preflight_payload = result.pop("preflight_diagnostic_payload", "")
        if not result.get("ok"):
            print(json.dumps({**result, "preserved_temp_root": str(temp_root)}, indent=2, sort_keys=True, default=str))
            return 1
        if local_preflight:
            if len(preflight_payload) != payload_bytes or result["artifact"]["row_count_read_back"] != 5:
                raise RuntimeError("synthetic runner preflight validation failed")
            print(json.dumps({"ok": True, "synthetic_only": True, "queue_payload_bytes_received": len(preflight_payload), "result": result}, indent=2, default=str))
            return 0
        destination = workspace / "outputs"
        destination.mkdir(exist_ok=True)
        final_artifact = destination / "step_2_targeted_request_extract.parquet"
        final_manifest = destination / "step_2_targeted_request_extract_run.json"
        final_profile = destination / "step_2_targeted_request_extract_profile.json"
        if final_artifact.exists() or final_manifest.exists() or final_profile.exists():
            raise RuntimeError("targeted output path already exists; refusing to overwrite it")
        shutil.move(result["artifact"]["temporary_path"], final_artifact)
        profile_path = temp_root / "targeted_extract_profile.json"
        if not profile_path.exists():
            raise RuntimeError("targeted query completed without a profile")
        shutil.move(profile_path, final_profile)
        result.update(
            {
                "dataset_repository": plan["dataset_repository"],
                "dataset_revision": plan["dataset_revision"],
                "sample_plan_path": str(PLAN_PATH),
                "sample_plan_sha256": sha256(PLAN_PATH),
                "artifact": {**result["artifact"], "path": str(final_artifact), "profile_path": str(final_profile)},
            }
        )
        final_manifest.write_text(json.dumps(result, indent=2, sort_keys=True, default=str) + "\n")
        print(json.dumps(result, indent=2, sort_keys=True, default=str))
        return 0
    finally:
        # Successful preflight files are always temporary. On a failed remote
        # run, retain the whole directory for possible recovery.
        if local_preflight:
            shutil.rmtree(temp_root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
