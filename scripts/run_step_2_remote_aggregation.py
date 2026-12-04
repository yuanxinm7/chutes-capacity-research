"""Run the approved Step 2 aggregation once under parent-process supervision."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timedelta
import hashlib
import json
import multiprocessing as mp
from queue import Empty
from pathlib import Path
import shutil
import sys
import time
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from src.dataset_catalog import aggregate_selected_model_account_minutes


REPOSITORY = "harvardMadsys/chutes_metadata"
REVISION = "85722e694bf7bb8a5a5ccdf70424fa5998372467"
CHUTE_ID = "154ad01c-a431-5744-83c8-651215124360"
WINDOW_START = datetime(1970, 1, 29)
WINDOW_END = datetime(1970, 2, 12)
REHASH_ROUND = 1
EXPECTED_REQUESTS = 103_445_671
EXPECTED_ACCOUNTS = 64_007
TIMEOUT_SECONDS = 30 * 60
MEMORY_LIMIT = "2GB"
TEMP_LIMIT = "30GB"
WARNING_TRANSFER_BYTES = 1_879_048_192


def directory_size(path: Path) -> int:
    return sum(entry.stat().st_size for entry in path.rglob("*") if entry.is_file())


def normalize(value: Any) -> Any:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, float) and (value != value or value in (float("inf"), float("-inf"))):
        return repr(value)
    if isinstance(value, dict):
        return {str(key): normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(item) for item in value]
    return value


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for block in iter(lambda: file.read(1_048_576), b""):
            digest.update(block)
    return digest.hexdigest()


def collect_http_logs(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    try:
        cursor = connection.execute("SELECT * FROM duckdb_logs_parsed('HTTP')")
        columns = [description[0] for description in cursor.description]
        entries = [dict(zip(columns, row)) for row in cursor.fetchall()]
        return normalize({"available": True, "entries": entries})
    except Exception as error:
        return {"available": False, "error": repr(error)}


def worker(
    temp_root_text: str,
    shard_paths: list[str],
    expected_requests: int,
    expected_accounts: int,
    queue: mp.Queue[dict[str, Any]],
    diagnostic_payload_bytes: int = 0,
) -> None:
    temp_root = Path(temp_root_text)
    profile_path = temp_root / "stage_profile.json"
    artifact_path = temp_root / "account_minute_tokens.parquet"
    try:
        connection = duckdb.connect()
        connection.execute("LOAD httpfs")
        connection.execute("SET threads = 1")
        connection.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
        connection.execute(f"SET max_temp_directory_size = '{TEMP_LIMIT}'")
        connection.execute(f"SET temp_directory = '{temp_root / 'duckdb-temp'}'")
        connection.execute("SET enable_http_metadata_cache = false")
        connection.execute("CALL enable_logging('HTTP')")
        started = time.monotonic()
        result = aggregate_selected_model_account_minutes(
            shard_paths,
            CHUTE_ID,
            WINDOW_START,
            WINDOW_END,
            REHASH_ROUND,
            artifact_path,
            connection,
            profile_output_path=profile_path,
        )
        elapsed = time.monotonic() - started
        if result.data_quality.total_requests != expected_requests:
            raise RuntimeError(
                f"expected {expected_requests} scoped requests, got {result.data_quality.total_requests}"
            )
        if result.data_quality.distinct_valid_accounts != expected_accounts:
            raise RuntimeError(
                f"expected {expected_accounts} valid accounts, got {result.data_quality.distinct_valid_accounts}"
            )
        if not result.data_quality.reconciles:
            raise RuntimeError("request/account data-quality counts do not reconcile")

        artifact_metadata = pq.read_metadata(artifact_path)
        read_back_rows = connection.execute(
            f"SELECT count(*) FROM read_parquet('{str(artifact_path).replace("'", "''")}')"
        ).fetchone()[0]
        all_missing_ct_aggregates = connection.execute(
            f"""
            SELECT count(*)
            FROM read_parquet('{str(artifact_path).replace("'", "''")}')
            WHERE ct_known_value_requests = 0 AND ct_missing_value_requests = request_count
            """
        ).fetchone()[0]
        if read_back_rows != result.data_quality.account_minute_rows:
            raise RuntimeError("artifact read-back row count does not match aggregation result")

        profile = json.loads(profile_path.read_text()) if profile_path.exists() else None
        payload = normalize(
            {
                    "ok": True,
                    "query_elapsed_seconds": elapsed,
                    "result": asdict(result),
                    "artifact": {
                        "temporary_path": str(artifact_path),
                        "size_bytes": artifact_path.stat().st_size,
                        "sha256": sha256(artifact_path),
                        "row_count_read_back": read_back_rows,
                        "row_group_count": artifact_metadata.num_row_groups,
                        "schema": str(artifact_metadata.schema.to_arrow_schema()),
                        "all_missing_ct_account_minute_rows": all_missing_ct_aggregates,
                    },
                    "profile": profile,
                    "http_logs": collect_http_logs(connection),
                    "settings": connection.execute(
                        "SELECT current_setting('threads'), current_setting('memory_limit'), "
                        "current_setting('max_temp_directory_size'), current_setting('temp_directory')"
                    ).fetchone(),
                }
        )
        # Local preflight only: deliberately exercise the queue with a payload
        # large enough to fill a pipe if the parent waits in join() first.
        if diagnostic_payload_bytes:
            payload["preflight_diagnostic_payload"] = "x" * diagnostic_payload_bytes
        queue.put(payload)
    except BaseException as error:
        queue.put({"ok": False, "error": repr(error)})


def main() -> int:
    workspace = Path(__file__).resolve().parents[1]
    local_preflight = "--local-preflight" in sys.argv[1:]
    diagnostic_payload_bytes = 0
    if "--large-queue-payload" in sys.argv[1:]:
        diagnostic_payload_bytes = 16 * 1_024 * 1_024
    temp_root = Path("/private/tmp") / f"chutes-step-2-{int(time.time())}"
    temp_root.mkdir()
    base = f"https://huggingface.co/datasets/{REPOSITORY}/resolve/{REVISION}/data/trace"
    shard_paths = [
        f"{base}/train-00001-of-00045.parquet?download=true",
        f"{base}/train-00002-of-00045.parquet?download=true",
    ]
    expected_requests = EXPECTED_REQUESTS
    expected_accounts = EXPECTED_ACCOUNTS
    if local_preflight:
        fixture_one = temp_root / "fixture-one.parquet"
        fixture_two = temp_root / "fixture-two.parquet"
        pq.write_table(
            pa.table(
                {
                    "chute_id": [CHUTE_ID, CHUTE_ID, "other"],
                    "user_id": ["user_a", "user_b", "user_c"],
                    "started_at": pa.array(
                        [WINDOW_START, WINDOW_START, WINDOW_START], type=pa.timestamp("us")
                    ),
                    "rehash_round": pa.array([REHASH_ROUND, REHASH_ROUND, REHASH_ROUND], type=pa.int32()),
                    "it": pa.array([2.0, 4.0, 9.0], type=pa.float32()),
                    "ot": pa.array([1.0, 3.0, 9.0], type=pa.float32()),
                    "ct": pa.array([None, 1.0, 9.0], type=pa.float32()),
                }
            ),
            fixture_one,
        )
        pq.write_table(
            pa.table(
                {
                    "chute_id": [CHUTE_ID],
                    "user_id": ["user_a"],
                    "started_at": pa.array([WINDOW_START + timedelta(minutes=1)], type=pa.timestamp("us")),
                    "rehash_round": pa.array([REHASH_ROUND], type=pa.int32()),
                    "it": pa.array([6.0], type=pa.float32()),
                    "ot": pa.array([2.0], type=pa.float32()),
                    "ct": pa.array([None], type=pa.float32()),
                }
            ),
            fixture_two,
        )
        shard_paths = [str(fixture_one), str(fixture_two)]
        expected_requests = 3
        expected_accounts = 2
    queue: mp.Queue[dict[str, Any]] = mp.Queue()
    process = mp.Process(
        target=worker,
        args=(
            str(temp_root),
            shard_paths,
            expected_requests,
            expected_accounts,
            queue,
            diagnostic_payload_bytes,
        ),
    )
    process.start()
    peak_rss = 0
    peak_temp_bytes = 0
    timed_out = False
    started = time.monotonic()
    result: dict[str, Any] | None = None
    while process.is_alive() and result is None:
        if time.monotonic() - started > TIMEOUT_SECONDS:
            timed_out = True
            process.terminate()
            process.join(30)
            break
        try:
            peak_rss = max(peak_rss, psutil.Process(process.pid).memory_info().rss)
        except psutil.Error:
            pass
        peak_temp_bytes = max(peak_temp_bytes, directory_size(temp_root))
        try:
            # Drain while the child is alive.  Waiting for join() first can
            # deadlock if a large diagnostic payload fills the queue pipe.
            result = queue.get(timeout=0.25)
        except Empty:
            pass
    process.join()
    peak_temp_bytes = max(peak_temp_bytes, directory_size(temp_root))
    elapsed = time.monotonic() - started
    if result is None:
        try:
            result = queue.get(timeout=1)
        except Empty:
            result = {"ok": False, "error": "worker produced no result"}
    preflight_payload = result.pop("preflight_diagnostic_payload", None)
    result["supervisor"] = {
        "elapsed_seconds": elapsed,
        "peak_rss_bytes": peak_rss,
        "peak_temp_bytes": peak_temp_bytes,
        "timed_out": timed_out,
        "exit_code": process.exitcode,
        "memory_limit": MEMORY_LIMIT,
        "temporary_disk_limit": TEMP_LIMIT,
        "transfer_warning_bytes": WARNING_TRANSFER_BYTES,
    }

    if not result.get("ok"):
        print(json.dumps(normalize(result), indent=2, sort_keys=True))
        shutil.rmtree(temp_root, ignore_errors=True)
        return 1

    outputs = workspace / "outputs"
    destination = temp_root / "preflight-artifacts" if local_preflight else outputs
    destination.mkdir(exist_ok=True)
    final_artifact = destination / "step_2_deepseek_v3_0324_account_minute_tokens.parquet"
    final_manifest = destination / "step_2_deepseek_v3_0324_account_minute_tokens_run.json"
    final_profile = destination / "step_2_deepseek_v3_0324_account_minute_tokens_profile.json"
    shutil.move(result["artifact"]["temporary_path"], final_artifact)
    profile_path = temp_root / "stage_profile.json"
    if profile_path.exists():
        shutil.move(profile_path, final_profile)
    result["artifact"]["path"] = str(final_artifact)
    result["artifact"]["profile_path"] = str(final_profile) if final_profile.exists() else None
    result["dataset_repository"] = REPOSITORY
    result["dataset_revision"] = REVISION
    result["chute_id"] = CHUTE_ID
    result["window_start_inclusive"] = WINDOW_START.isoformat(sep=" ")
    result["window_end_exclusive"] = WINDOW_END.isoformat(sep=" ")
    result["rehash_round"] = REHASH_ROUND
    result["expected_ranking"] = {
        "total_requests": expected_requests,
        "distinct_valid_accounts": expected_accounts,
    }
    final_manifest.write_text(json.dumps(normalize(result), indent=2, sort_keys=True) + "\n")
    if local_preflight:
        if not final_artifact.exists() or not final_manifest.exists() or not final_profile.exists():
            raise RuntimeError("local preflight did not create all expected artifacts")
        result["local_preflight"] = {
            "synthetic_only": True,
            "queue_payload_bytes_received": len(preflight_payload or ""),
        }
    print(json.dumps(normalize(result), indent=2, sort_keys=True))
    shutil.rmtree(temp_root, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
