"""End-to-end synthetic preflight coverage for the full request extractor."""

import json
from pathlib import Path
import subprocess
import sys


def test_full_request_extract_local_preflight_preserves_source_schema_and_nulls() -> None:
    workspace = Path(__file__).resolve().parents[1]
    completed = subprocess.run(
        [sys.executable, "scripts/run_step_2_full_request_extract.py", "--local-preflight"],
        cwd=workspace,
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    result = json.loads(completed.stdout)

    assert result["ok"] is True
    assert result["synthetic_only"] is True
    assert result["queue_payload_bytes_received"] == 16 * 1_024 * 1_024
    artifact = result["result"]["artifact"]
    assert artifact["schema_names"] == [
        "invocation_id", "function_name", "chute_id", "user_id", "rehash_round", "instance_id",
        "started_at", "completed_at", "it", "ot", "ct", "ttft",
    ]
    assert artifact["validation"]["request_count"] == 5
    assert artifact["validation"]["distinct_valid_accounts"] == 3
    assert artifact["validation"]["null_input_rows"] == 1
    assert artifact["validation"]["null_output_rows"] == 1
    assert artifact["validation"]["null_cached_rows"] == 5
    assert len(artifact["sha256"]) == 64
    preflight = result["result"]["preflight_artifacts"]
    assert preflight["artifact_sha256_rechecked"] == artifact["sha256"]
    assert len(preflight["plan_sha256_rechecked"]) == 64
    assert preflight["profile_exists"] is True
    assert result["result"]["supervisor"]["timed_out"] is False
