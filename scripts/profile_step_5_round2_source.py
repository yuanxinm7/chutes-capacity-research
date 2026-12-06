"""Reproduce the Step 5 B1b descriptive source-quality profile (local, read-only).

Usage (writes once; refuses to overwrite)::

    .venv/bin/python scripts/profile_step_5_round2_source.py \
        --run-dir outputs/step_5_round2_extract/round2_42day_20261206 \
        --output outputs/step_5_round2_b2/b1b_profile_reproduction.json

Reads only the six validated block sources and their manifests.  See
``src/source_profile.py`` for the exact quantile convention.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb  # noqa: E402

from src.source_profile import QS, VALID_ACCOUNT, block_profile, disc_from_histogram, merge  # noqa: E402

WORKSPACE = Path(__file__).resolve().parents[1]
BLOCKS = ["b1", "b2", "b3", "b4", "b5", "b6"]
RUN_DIR: Path
OUTPUT: Path


def connect():
    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET temp_directory = ?", [str(OUTPUT.parent / "profile_tmp")])
    con.execute("SET max_temp_directory_size = '30GB'")
    return con


def main(argv: list[str] | None = None) -> int:
    global RUN_DIR, OUTPUT
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args(argv)
    RUN_DIR, OUTPUT = arguments.run_dir.resolve(), arguments.output.resolve()
    if (WORKSPACE / "outputs").resolve() not in OUTPUT.parents:
        raise SystemExit("output must be inside the Git-excluded outputs/ directory")
    if OUTPUT.exists():
        raise SystemExit(f"refusing to overwrite {OUTPUT}")
    started = time.time()
    manifests = {b: json.loads((RUN_DIR / "blocks" / b / "manifest.json").read_text()) for b in BLOCKS}
    paths = {b: RUN_DIR / "blocks" / b / "source.parquet" for b in BLOCKS}
    # Cross-block structural checks from durable manifests.
    checks = {}
    spans = [(manifests[b]["block"]["start_inclusive"], manifests[b]["block"]["end_exclusive"]) for b in BLOCKS]
    checks["contiguous_nonoverlapping"] = all(spans[i][1] == spans[i + 1][0] for i in range(len(spans) - 1))
    checks["window"] = [spans[0][0], spans[-1][1]]
    ranges = [manifests[b]["validation"]["invocation_id_range"] for b in BLOCKS]
    ordered = sorted(ranges)
    checks["invocation_id_ranges"] = dict(zip(BLOCKS, ranges))
    checks["invocation_id_ranges_disjoint"] = all(ordered[i][1] < ordered[i + 1][0] for i in range(len(ordered) - 1))
    checks["runner_cross_block_semijoin"] = {b: manifests[b]["validation"]["cross_block_duplicates"] for b in BLOCKS}
    checks["per_block_distinct_ids_equal_rows"] = {b: manifests[b]["validation"]["summary"]["distinct_invocation_ids"] == manifests[b]["artifact"]["num_rows"] for b in BLOCKS}
    checks["per_block_day_sum_equals_total"] = {b: sum(d["requests"] for d in manifests[b]["validation"]["days"]) == manifests[b]["validation"]["summary"]["request_count"] == manifests[b]["artifact"]["num_rows"] for b in BLOCKS}
    con = connect()
    all_files = "[" + ", ".join(f"'{paths[b]}'" for b in BLOCKS) + "]"
    total_rows, distinct_accounts, invalid = con.execute(
        f"SELECT count(*), count(DISTINCT user_id) FILTER (WHERE {VALID_ACCOUNT}), count(*) FILTER (WHERE NOT ({VALID_ACCOUNT})) FROM read_parquet({all_files})").fetchone()
    checks["total_rows_scanned"] = total_rows
    checks["sum_of_block_rows"] = sum(manifests[b]["artifact"]["num_rows"] for b in BLOCKS)
    checks["request_conservation"] = total_rows == checks["sum_of_block_rows"]
    blocks = {}
    for b in BLOCKS:
        t = time.time()
        blocks[b] = block_profile(con, paths[b])
        blocks[b]["seconds"] = time.time() - t
    full = {}
    # Descriptive location of the observed early-April change in daily active accounts (same rehash round only).
    full["hourly_1970_03_31_to_04_01"] = [dict(zip(["hour", "requests", "distinct_valid_accounts", "it_ot_both_null"], (str(r[0]),) + r[1:])) for r in con.execute(f"""
        SELECT date_trunc('hour', started_at) h, count(*), count(DISTINCT user_id) FILTER (WHERE {VALID_ACCOUNT}), count(*) FILTER (WHERE it IS NULL AND ot IS NULL)
        FROM read_parquet('{paths["b2"]}') WHERE started_at >= TIMESTAMP '1970-03-31' AND started_at < TIMESTAMP '1970-04-02' GROUP BY 1 ORDER BY 1""").fetchall()]
    full["accounts_03_31_also_active_04_01_same_round"] = con.execute(f"""
        WITH a AS (SELECT DISTINCT user_id FROM read_parquet('{paths["b2"]}') WHERE {VALID_ACCOUNT} AND started_at >= TIMESTAMP '1970-03-31' AND started_at < TIMESTAMP '1970-04-01'),
             b AS (SELECT DISTINCT user_id FROM read_parquet('{paths["b2"]}') WHERE {VALID_ACCOUNT} AND started_at >= TIMESTAMP '1970-04-01' AND started_at < TIMESTAMP '1970-04-02')
        SELECT (SELECT count(*) FROM a), (SELECT count(*) FROM b), (SELECT count(*) FROM a JOIN b USING (user_id))""").fetchone()
    full["weekly_distinct_valid_accounts"] = {b: manifests[b]["validation"]["summary"]["distinct_valid_accounts"] for b in BLOCKS}
    full["first_14_days_distinct_valid_accounts_exact"] = con.execute(
        f"SELECT count(DISTINCT user_id) FILTER (WHERE {VALID_ACCOUNT}) FROM read_parquet(['{paths['b1']}', '{paths['b2']}'])").fetchone()[0]
    full["first_28_days_distinct_valid_accounts_exact"] = con.execute(
        f"SELECT count(DISTINCT user_id) FILTER (WHERE {VALID_ACCOUNT}) FROM read_parquet([{', '.join(repr(str(paths[b])) for b in BLOCKS[:4])}])").fetchone()[0]
    for field in ("it", "ot"):
        hist = merge([blocks[b][f"{field}_histogram"] for b in BLOCKS])
        full[f"{field}_valid_count"] = sum(c for _, c in hist)
        full[f"{field}_quantile_disc"] = {str(x): disc_from_histogram(hist, x) for x in QS}
    for b in BLOCKS:
        blocks[b]["it_distinct_values"] = len(blocks[b].pop("it_histogram"))
        blocks[b]["ot_distinct_values"] = len(blocks[b].pop("ot_histogram"))
    script = Path(__file__).read_bytes() + (WORKSPACE / "src" / "source_profile.py").read_bytes()
    result = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "duckdb_version": duckdb.__version__,
        "script_sha256": hashlib.sha256(script).hexdigest(),
        "source_sha256": {b: manifests[b]["artifact"]["sha256"] for b in BLOCKS},
        "checks": checks,
        "full_window": {"rows": total_rows, "distinct_valid_accounts_exact": distinct_accounts, "invalid_account_rows": invalid, **full},
        "blocks": blocks,
        "elapsed_seconds": time.time() - started,
    }
    OUTPUT.write_text(json.dumps(result, indent=2, sort_keys=True, default=str))
    print(json.dumps({"ok": True, "elapsed": result["elapsed_seconds"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
