"""Exact descriptive source-quality profile of round-2 block sources (Step 5 B1b).

Tracked, path-independent version of the Git-excluded B1b profiler
(``outputs/step_5_round2_extract/b1b_descriptive_profile.py``, SHA-256
``c794178e…74ff``) whose output documented the B1b findings.  Logic is
unchanged; only file locations became parameters.

Quantile convention: the order statistic x_(ceil(n q)) (one-based), which is
exactly what DuckDB ``quantile_disc`` returns (1..100 -> p50 = 50; 1..101 ->
p50 = 51).  Full-window quantiles are computed from merged exact value
histograms, and each block's histogram-derived quantiles are checked against
``quantile_disc`` (an ``AssertionError`` otherwise).
"""

from __future__ import annotations

from fractions import Fraction
import math
from pathlib import Path

QS = [0.5, 0.9, 0.99, 0.999, 0.9999]
VALID = "{f} IS NOT NULL AND isfinite({f}) AND {f} >= 0 AND {f} = floor({f})"
VALID_ACCOUNT = "user_id IS NOT NULL AND trim(user_id) <> ''"


def disc_from_histogram(hist: list[tuple[float, int]], q: float) -> float:
    """Order statistic x_(ceil(n*q)) (1-based), the project p99 rule; matches DuckDB quantile_disc (checked per block)."""
    n = sum(c for _, c in hist)
    index = math.ceil(n * Fraction(str(q))) - 1
    seen = 0
    for value, count in hist:
        seen += count
        if seen > index:
            return value
    raise ValueError


def block_profile(con, path: Path) -> dict:
    src = f"read_parquet('{path}')"
    vi, vo = VALID.format(f="it"), VALID.format(f="ot")
    row = con.execute(f"""
        SELECT count(*),
               count(*) FILTER (WHERE it IS NULL AND ot IS NULL),
               count(*) FILTER (WHERE it IS NULL AND ot IS NOT NULL),
               count(*) FILTER (WHERE it IS NOT NULL AND ot IS NULL),
               count(*) FILTER (WHERE ct IS NOT NULL),
               count(*) FILTER (WHERE ttft IS NULL),
               count(*) FILTER (WHERE ttft IS NULL AND it IS NOT NULL),
               count(*) FILTER (WHERE completed_at IS NULL),
               count(*) FILTER (WHERE completed_at IS NULL AND it IS NOT NULL),
               count(*) FILTER (WHERE ttft IS NOT NULL AND NOT (isfinite(ttft) AND ttft >= 0)),
               count(*) FILTER (WHERE completed_at IS NOT NULL AND completed_at < started_at),
               max(it) FILTER (WHERE {vi}), max(ot) FILTER (WHERE {vo}),
               count(*) FILTER (WHERE {vi} AND it > 1000000),
               count(*) FILTER (WHERE {vo} AND ot > 32768),
               count(*) FILTER (WHERE {vo} AND ot > 131072),
               count(*) FILTER (WHERE {vi} AND it > 128000),
               count(*) FILTER (WHERE {vi} AND it > 256000),
               count(*) FILTER (WHERE {vi} AND it = 0),
               count(*) FILTER (WHERE {vo} AND ot = 0)
        FROM {src}""").fetchone()
    keys = ["rows", "it_ot_both_null", "it_null_only", "ot_null_only", "ct_non_null", "ttft_null", "ttft_null_with_recorded_tokens",
            "completed_at_null", "completed_at_null_with_recorded_tokens", "ttft_invalid_non_null", "completed_before_started",
            "max_valid_it", "max_valid_ot", "valid_it_above_1000000", "valid_ot_above_32768", "valid_ot_above_131072",
            "valid_it_above_128000", "valid_it_above_256000", "valid_it_zero", "valid_ot_zero"]
    out = dict(zip(keys, row))
    q = ", ".join(f"quantile_disc(it, {x}) FILTER (WHERE {vi})" for x in QS)
    out["it_quantile_disc"] = dict(zip(map(str, QS), con.execute(f"SELECT {q} FROM {src}").fetchone()))
    q = ", ".join(f"quantile_disc(ot, {x}) FILTER (WHERE {vo})" for x in QS)
    out["ot_quantile_disc"] = dict(zip(map(str, QS), con.execute(f"SELECT {q} FROM {src}").fetchone()))
    out["top5_it"] = [dict(zip(["it", "ot", "ttft", "function_name", "completed_at_null"], r)) for r in con.execute(
        f"SELECT it, ot, ttft, function_name, completed_at IS NULL FROM {src} WHERE {vi} ORDER BY it DESC LIMIT 5").fetchall()]
    out["top5_ot"] = [dict(zip(["ot", "it", "ttft", "function_name", "completed_at_null"], r)) for r in con.execute(
        f"SELECT ot, it, ttft, function_name, completed_at IS NULL FROM {src} WHERE {vo} ORDER BY ot DESC LIMIT 5").fetchall()]
    out["function_names"] = dict(con.execute(f"SELECT function_name, count(*) FROM {src} GROUP BY 1 ORDER BY 2 DESC").fetchall())
    out["daily"] = [dict(zip(["day", "requests", "it_ot_both_null", "ttft_null", "completed_at_null", "valid_it_above_131072", "valid_it_above_163840",
                              "user_id_prefixes", "user_id_length_min", "user_id_length_max", "invocation_id_min", "invocation_id_max"], (str(r[0]),) + r[1:])) for r in con.execute(f"""
        SELECT date_trunc('day', started_at) d, count(*), count(*) FILTER (WHERE it IS NULL AND ot IS NULL),
               count(*) FILTER (WHERE ttft IS NULL), count(*) FILTER (WHERE completed_at IS NULL),
               count(*) FILTER (WHERE {vi} AND it > 131072), count(*) FILTER (WHERE {vi} AND it > 163840),
               list_sort(list_distinct(list(split_part(user_id, '_', 1)))), min(length(user_id)), max(length(user_id)),
               min(invocation_id), max(invocation_id)
        FROM {src} GROUP BY 1 ORDER BY 1""").fetchall()]
    out["it_histogram"] = con.execute(f"SELECT it, count(*) FROM {src} WHERE {vi} GROUP BY 1 ORDER BY 1").fetchall()
    out["ot_histogram"] = con.execute(f"SELECT ot, count(*) FROM {src} WHERE {vo} GROUP BY 1 ORDER BY 1").fetchall()
    for field in ("it", "ot"):
        derived = {str(x): disc_from_histogram(out[f"{field}_histogram"], x) for x in QS}
        if derived != {k: float(v) for k, v in out[f"{field}_quantile_disc"].items()}:
            raise AssertionError(f"histogram rule does not reproduce quantile_disc for {field} in {path}")
    return out


def merge(histograms: list[list]) -> list[tuple[float, int]]:
    total: dict[float, int] = {}
    for hist in histograms:
        for value, count in hist:
            total[value] = total.get(value, 0) + count
    return sorted(total.items())
