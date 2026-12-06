"""Step 6 Gate C: descriptive source-quality profiles of the acquired candidate blocks (local, read-only).

For each validated block and each complete 14-day window (both block files read
together; never a sum of per-block distinct counts) reports offered requests, distinct
valid accounts, daily coverage, token validity and missingness, exact quantiles and
extremes, threshold counts (131072 / 163840; diagnostic only), cached-token, TTFT and
completion availability, valid-duration summaries, exact token totals and
function_name composition (with per-function token characteristics).  No filtering,
clipping, imputation or aggregation into account-minutes is performed.

Usage::

    .venv/bin/python scripts/profile_gate_c_sources.py --round 4 --blocks b1 --output outputs/step_6_gate_c/profiles/round_4_b1.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))

from src import blockwise_extraction as bx  # noqa: E402
from src import gate_c_acquisition as gca  # noqa: E402

QUANTILES = (0.01, 0.05, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 0.999)
VALID_ACCOUNT = "user_id IS NOT NULL AND trim(user_id) <> ''"


def finite(f: str) -> str:
    return f"({f} IS NOT NULL AND NOT isnan({f}) AND NOT isinf({f}))"


def valid(f: str) -> str:
    return f"({finite(f)} AND {f} >= 0 AND {f} = floor({f}))"


def token_sql(f: str) -> list[str]:
    q = ", ".join(str(x) for x in QUANTILES)
    return [
        f"count(*) FILTER (WHERE {f} IS NULL) AS {f}_null",
        f"count(*) FILTER (WHERE {f} IS NOT NULL AND (isnan({f}) OR isinf({f}))) AS {f}_non_finite",
        f"count(*) FILTER (WHERE {finite(f)} AND {f} < 0) AS {f}_negative",
        f"count(*) FILTER (WHERE {finite(f)} AND {f} >= 0 AND {f} <> floor({f})) AS {f}_fractional",
        f"count(*) FILTER (WHERE {valid(f)}) AS {f}_valid",
        f"count(*) FILTER (WHERE {valid(f)} AND {f} = 0) AS {f}_valid_zero",
        f"sum(CASE WHEN {valid(f)} THEN CAST({f} AS HUGEINT) END) AS {f}_valid_sum",
        f"min({f}) FILTER (WHERE {valid(f)}) AS {f}_valid_min",
        f"max({f}) FILTER (WHERE {valid(f)}) AS {f}_valid_max",
        f"avg({f}) FILTER (WHERE {valid(f)}) AS {f}_valid_mean",
        f"quantile_disc({f}, [{q}]) FILTER (WHERE {valid(f)}) AS {f}_valid_quantiles_exact",
        f"count(*) FILTER (WHERE {valid(f)} AND {f} > 131072) AS {f}_valid_above_131072",
        f"count(*) FILTER (WHERE {valid(f)} AND {f} > 163840) AS {f}_valid_above_163840",
    ]


def profile(connection, files: list[str]) -> dict:
    source = f"read_parquet({files!r})"
    duration = "epoch(completed_at - started_at)"
    parts = [
        "count(*) AS requests", "count(DISTINCT invocation_id) AS distinct_invocation_ids",
        f"count(*) FILTER (WHERE NOT ({VALID_ACCOUNT})) AS invalid_account_requests",
        f"count(DISTINCT user_id) FILTER (WHERE {VALID_ACCOUNT}) AS distinct_valid_accounts",
        "min(started_at) AS min_started_at", "max(started_at) AS max_started_at",
        "count(DISTINCT instance_id) AS distinct_instance_ids",
        "count(*) FILTER (WHERE it IS NULL AND ot IS NULL) AS it_and_ot_both_null",
        "count(*) FILTER (WHERE it IS NULL AND ot IS NOT NULL) AS it_only_null",
        "count(*) FILTER (WHERE it IS NOT NULL AND ot IS NULL) AS ot_only_null",
        f"count(*) FILTER (WHERE {valid('it')} AND {valid('ot')}) AS it_and_ot_both_valid",
        f"count(*) FILTER (WHERE {valid('it')} AND {valid('ot')} AND ot = 0) AS both_valid_with_zero_output",
        "count(*) FILTER (WHERE ct IS NOT NULL) AS ct_non_null",
        "count(*) FILTER (WHERE ttft IS NULL) AS ttft_null",
        f"count(*) FILTER (WHERE {finite('ttft')} AND ttft >= 0) AS ttft_valid_nonnegative",
        f"count(*) FILTER (WHERE {finite('ttft')} AND ttft < 0) AS ttft_negative",
        f"quantile_disc(ttft, [0.5, 0.9, 0.99]) FILTER (WHERE {finite('ttft')} AND ttft >= 0) AS ttft_quantiles_exact",
        "count(*) FILTER (WHERE completed_at IS NULL) AS completed_at_null",
        f"count(*) FILTER (WHERE completed_at IS NOT NULL AND completed_at < started_at) AS negative_duration",
        f"count(*) FILTER (WHERE completed_at IS NOT NULL AND completed_at >= started_at) AS valid_duration",
        f"quantile_disc({duration}, [0.5, 0.9, 0.99, 0.999]) FILTER (WHERE completed_at >= started_at) AS duration_seconds_quantiles_exact",
        f"max({duration}) FILTER (WHERE completed_at >= started_at) AS duration_seconds_max",
    ] + token_sql("it") + token_sql("ot") + token_sql("ct")
    cursor = connection.execute(f"SELECT {', '.join(parts)} FROM {source}")
    names = [d[0] for d in cursor.description]
    out = {n: (int(v) if hasattr(v, "__int__") and type(v).__name__ in ("int", "Decimal") else v) for n, v in zip(names, cursor.fetchone())}
    for key, value in list(out.items()):
        if key.endswith("_valid_sum") and value is not None:
            out[key] = int(value)
    out["daily"] = [{"day": str(d), "requests": int(r), "distinct_valid_accounts": int(a), "it_valid_sum": int(i or 0), "ot_valid_sum": int(o or 0)}
                    for d, r, a, i, o in connection.execute(
                        f"SELECT date_trunc('day', started_at) d, count(*), count(DISTINCT user_id) FILTER (WHERE {VALID_ACCOUNT}), "
                        f"sum(CASE WHEN {valid('it')} THEN CAST(it AS HUGEINT) END), sum(CASE WHEN {valid('ot')} THEN CAST(ot AS HUGEINT) END) "
                        f"FROM {source} GROUP BY d ORDER BY d").fetchall()]
    out["function_names"] = [
        {"function_name": f, "requests": int(r), "share": int(r) / out["requests"], "it_and_ot_both_null": int(bn),
         "it_valid": int(iv), "ot_valid": int(ov), "ot_valid_zero": int(oz), "ttft_null": int(tn),
         "it_valid_median": im, "ot_valid_median": om, "it_valid_max": ix, "ot_valid_max": ox}
        for f, r, bn, iv, ov, oz, tn, im, om, ix, ox in connection.execute(
            f"SELECT function_name, count(*), count(*) FILTER (WHERE it IS NULL AND ot IS NULL), "
            f"count(*) FILTER (WHERE {valid('it')}), count(*) FILTER (WHERE {valid('ot')}), count(*) FILTER (WHERE {valid('ot')} AND ot = 0), "
            f"count(*) FILTER (WHERE ttft IS NULL), quantile_disc(it, 0.5) FILTER (WHERE {valid('it')}), quantile_disc(ot, 0.5) FILTER (WHERE {valid('ot')}), "
            f"max(it) FILTER (WHERE {valid('it')}), max(ot) FILTER (WHERE {valid('ot')}) "
            f"FROM {source} GROUP BY function_name ORDER BY count(*) DESC").fetchall()]
    out["top_input_extremes"] = [{"it": i, "ot": o, "function_name": f} for i, o, f in connection.execute(
        f"SELECT it, ot, function_name FROM {source} WHERE {valid('it')} ORDER BY it DESC, invocation_id LIMIT 5").fetchall()]
    out["top_output_extremes"] = [{"it": i, "ot": o, "function_name": f} for i, o, f in connection.execute(
        f"SELECT it, ot, function_name FROM {source} WHERE {valid('ot')} ORDER BY ot DESC, invocation_id LIMIT 5").fetchall()]
    return out


def main(argv: list[str] | None = None) -> int:
    import duckdb

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--round", type=int, choices=(3, 4), required=True)
    parser.add_argument("--blocks", nargs="+", choices=("b1", "b2"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    out = args.output.resolve()
    if (WORKSPACE / "outputs").resolve() not in out.parents:
        parser.error("output must be under the Git-excluded outputs/")
    run_dir = gca.Layout(WORKSPACE).run_dir(args.round)
    completed = gca.completed_blocks(run_dir)
    files, provenance = [], []
    for block in args.blocks:
        if block not in completed:
            raise SystemExit(f"block {block} is not complete")
        path = run_dir / bx.BLOCKS_DIRECTORY / block / bx.SOURCE_FILE
        marker = json.loads((path.parent / bx.MARKER_FILE).read_text())
        digest = bx.sha256_file(path)
        if digest != marker["files"][bx.SOURCE_FILE]["sha256"]:
            raise SystemExit(f"{path} does not match its completion marker")
        files.append(str(path))
        provenance.append({"block": block, "path": str(path.relative_to(WORKSPACE)), "sha256": digest, "size_bytes": path.stat().st_size})
    connection = duckdb.connect()
    connection.execute("SET memory_limit='2GB'; SET threads=1")
    report = {"round": args.round, "chute_id": gca.APPROVED[args.round]["chute_id"], "blocks": args.blocks, "sources": provenance,
              "note": "descriptive only; no filtering; ct nulls are not zero cached tokens; missing tokens are not assumed to be rate-limited or zero-work",
              "profile": profile(connection, files)}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, sort_keys=True, default=str))
    print(json.dumps({"output": str(out.relative_to(WORKSPACE)), "sha256": hashlib.sha256(out.read_bytes()).hexdigest()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
