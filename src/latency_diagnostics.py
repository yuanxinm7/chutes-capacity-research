"""Step 10A: read-only latency-measurement diagnostics of the immutable request-level sources.

One DuckDB aggregation pass per source block (GROUPING SETS over a single scan)
produces small, mergeable count tables: measurement-availability counts and
log-binned histograms of TTFT, invocation duration and a duration-derived
average TPOT proxy.  Nothing request-level is written; sources are only read.

Definitions (fixed prospectively in research_notes.md, Step 10A section 2.3):

* Offered population: every scoped row (exact chute, rehash round, half-open
  window on ``started_at``), every ``function_name``.
* Primary recorded-token workload: the unchanged B2 ``included`` predicate at
  the 131,072 input cap (valid account, ``it``/``ot`` non-null, finite,
  non-negative, integer; ``it`` <= 131,072).  Other rows carry their B2
  exclusion reason.
* Classes: ``stream`` (chat_stream, completion_stream), ``nonstream``
  (chat, completion), ``other`` (everything else, e.g. get_models).
* Input buckets (``it``): i0 [0, 1,024), i1 [1,024, 4,096), i2 [4,096, 16,384),
  i3 [16,384, 32,768), i4 [32,768, 65,536), i5 [65,536, 131,072], i6 > 131,072,
  na (null, non-finite or negative).
* Output buckets (``ot``): o0 = 0, o1 = 1, o2 [2, 64), o3 [64, 256),
  o4 [256, 1,024), o5 [1,024, 4,096), o6 >= 4,096, na.
* TTFT status: missing / nonfinite / negative / zero / positive.  Valid = zero
  or positive.  Duration = completed_at - started_at (microseconds -> seconds);
  status missing / negative / zero / positive; valid = zero or positive.
* Consistency (both valid): ``ttft_gt_duration`` when ttft > duration, else
  ``consistent``; ``na`` otherwise.
* TPOT proxy = (duration - ttft) / (ot - 1), only for rows passing, in order:
  stream class, primary workload, valid duration, valid TTFT, consistent,
  ot > 1.  The first failed check is recorded.  No clipping or imputation.
* Demand bands from the existing primary account-minute derivatives: minutes
  ranked by real aggregate input (and, separately, output) tokens, larger
  first, earlier minute on ties, over the complete minute grid (zeros
  included).  high = ranks 1..ceil(n/100); ordinary = ranks
  floor(n/4)+1..floor(3n/4); low = ranks > floor(9n/10); other = rest.
* Histograms: bin b = floor(100 * log10(x)) for x > 0 (width 10**0.01, 2.33 %);
  zero values in bin ZERO_BIN.  Quantile q of n values = ascending order
  statistic x_(ceil(q n)) located to its bin; the reported value is the bin's
  upper edge (exact value within a factor 10**-0.01 below it).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from fractions import Fraction
import math
from typing import Iterable, Mapping, Sequence

from src.round2_filtering import TOKEN_VALID, VALID_ACCOUNT, _lit, _reason

CAP = 131072
ZERO_BIN = -999_998
NA_BIN = -999_999
NA = "na"
INPUT_EDGES = (1024, 4096, 16384, 32768, 65536)
INPUT_BUCKETS = ("i0", "i1", "i2", "i3", "i4", "i5", "i6", NA)
INPUT_LABELS = {"i0": "0–1,023", "i1": "1,024–4,095", "i2": "4,096–16,383", "i3": "16,384–32,767",
                "i4": "32,768–65,535", "i5": "65,536–131,072", "i6": ">131,072", NA: "unavailable"}
OUTPUT_BUCKETS = ("o0", "o1", "o2", "o3", "o4", "o5", "o6", NA)
OUTPUT_LABELS = {"o0": "0", "o1": "1", "o2": "2–63", "o3": "64–255", "o4": "256–1,023", "o5": "1,024–4,095",
                 "o6": "≥4,096", NA: "unavailable"}
BANDS = ("high", "ordinary", "low", "other")
TPOT_REASONS = ("eligible", "not_stream", "not_primary", "no_valid_duration", "no_valid_ttft", "ttft_gt_duration", "ot_le_1")
QUANTILES = (0.5, 0.9, 0.95, 0.99)


# ----------------------------------------------------------------------------- demand bands

def band_ranks(n: int) -> dict[str, tuple[int, int]]:
    """Inclusive one-based rank ranges (1 = busiest) of each named band."""
    high = math.ceil(n / 100)
    return {"high": (1, high), "ordinary": (n // 4 + 1, (3 * n) // 4), "low": ((9 * n) // 10 + 1, n)}


def assign_bands(minutes: Sequence[datetime], values: Sequence[float]) -> dict[datetime, str]:
    """Band per minute: rank by value descending, earlier minute first on ties (approved convention)."""
    if len(minutes) != len(values) or len(set(minutes)) != len(minutes):
        raise ValueError("minutes must be unique and aligned with values")
    order = sorted(range(len(minutes)), key=lambda i: (-values[i], minutes[i]))
    ranges = band_ranks(len(minutes))
    out: dict[datetime, str] = {}
    for rank0, i in enumerate(order):
        rank = rank0 + 1
        out[minutes[i]] = next((b for b, (lo, hi) in ranges.items() if lo <= rank <= hi), "other")
    return out


def minute_grid(start: datetime, end: datetime) -> list[datetime]:
    n = int((end - start).total_seconds() // 60)
    return [start + timedelta(minutes=k) for k in range(n)]


# ----------------------------------------------------------------------------- SQL

def _bucket_sql(field: str, edges: Sequence[int], labels: Sequence[str], cap_label: str | None) -> str:
    parts = [f"WHEN {field} IS NULL OR NOT isfinite({field}) OR {field} < 0 THEN '{NA}'"]
    for edge, label in zip(edges, labels):
        parts.append(f"WHEN {field} < {edge} THEN '{label}'")
    return "CASE " + " ".join(parts) + " {tail} END".format(tail=cap_label)


def input_bucket_sql(field: str = "it") -> str:
    tail = f"WHEN {field} <= {CAP} THEN 'i5' ELSE 'i6'"
    return _bucket_sql(field, INPUT_EDGES, INPUT_BUCKETS[:5], tail)


def output_bucket_sql(field: str = "ot") -> str:
    return (f"CASE WHEN {field} IS NULL OR NOT isfinite({field}) OR {field} < 0 THEN '{NA}' "
            f"WHEN {field} = 0 THEN 'o0' WHEN {field} < 2 THEN 'o1' WHEN {field} < 64 THEN 'o2' "
            f"WHEN {field} < 256 THEN 'o3' WHEN {field} < 1024 THEN 'o4' WHEN {field} < 4096 THEN 'o5' ELSE 'o6' END")


def _bin(expr: str) -> str:
    return f"CASE WHEN {expr} IS NULL THEN {NA_BIN} WHEN {expr} = 0 THEN {ZERO_BIN} ELSE CAST(floor(100 * log10({expr})) AS INTEGER) END"


GROUPING_SETS = {
    # id: grouping columns
    "availability": ("cls", "pop", "ib", "ob", "band_in", "ttft_st", "dur_st", "cons", "tpot_reason"),
    "availability_band_out": ("cls", "pop", "band_out", "ttft_st", "dur_st"),
    "ttft_hist": ("cls", "pop", "ib", "band_in", "ttft_bin"),
    "ttft_hist_band_out": ("cls", "pop", "ib", "band_out", "ttft_bin"),
    "duration_hist": ("cls", "pop", "ib", "ob", "band_in", "dur_bin"),
    "tpot_hist": ("pop", "ib", "ob", "band_in", "tpot_bin"),
    "excess_hist": ("cls", "pop", "excess_bin"),
}
ALL_COLUMNS = ("cls", "pop", "ib", "ob", "band_in", "band_out", "ttft_st", "dur_st", "cons", "tpot_reason",
               "ttft_bin", "dur_bin", "tpot_bin", "excess_bin")


def block_query(source_sql: str, chute_id: str, rehash_round: int, start: datetime, end: datetime, band_table: str) -> str:
    """Single-scan aggregation of one source block.  ``band_table`` has columns (minute, band_in, band_out)."""
    scope = (f"chute_id = {_lit(chute_id)} AND rehash_round = {int(rehash_round)} "
             f"AND started_at >= TIMESTAMP {_lit(start.isoformat(sep=' '))} AND started_at < TIMESTAMP {_lit(end.isoformat(sep=' '))}")
    ttft_valid = "(ttft IS NOT NULL AND isfinite(ttft) AND ttft >= 0)"
    sets = ", ".join("(" + ", ".join(cols) + ")" for cols in GROUPING_SETS.values())
    gid = "GROUPING(" + ", ".join(ALL_COLUMNS) + ")"
    return f"""
WITH s AS (
  SELECT function_name, user_id, it, ot, ttft, started_at, completed_at,
         CASE WHEN completed_at IS NULL THEN NULL ELSE epoch_us(completed_at) - epoch_us(started_at) END AS dur_us
  FROM {source_sql} WHERE {scope}
), r AS (
  SELECT
    CASE WHEN function_name IN ('chat_stream', 'completion_stream') THEN 'stream'
         WHEN function_name IN ('chat', 'completion') THEN 'nonstream' ELSE 'other' END AS cls,
    {_reason(CAP)} AS pop,
    {input_bucket_sql()} AS ib,
    {output_bucket_sql()} AS ob,
    coalesce(b.band_in, 'other') AS band_in,
    coalesce(b.band_out, 'other') AS band_out,
    CASE WHEN ttft IS NULL THEN 'missing' WHEN NOT isfinite(ttft) THEN 'nonfinite' WHEN ttft < 0 THEN 'negative'
         WHEN ttft = 0 THEN 'zero' ELSE 'positive' END AS ttft_st,
    CASE WHEN dur_us IS NULL THEN 'missing' WHEN dur_us < 0 THEN 'negative' WHEN dur_us = 0 THEN 'zero' ELSE 'positive' END AS dur_st,
    CASE WHEN {ttft_valid} AND dur_us >= 0 THEN (CASE WHEN ttft * 1e6 > dur_us THEN 'ttft_gt_duration' ELSE 'consistent' END) ELSE '{NA}' END AS cons,
    ot, ttft, dur_us
  FROM s LEFT JOIN {band_table} b ON date_trunc('minute', s.started_at) = b.minute
), t AS (
  SELECT *,
    CASE WHEN cls != 'stream' THEN 'not_stream'
         WHEN pop != 'included' THEN 'not_primary'
         WHEN dur_us IS NULL OR dur_us < 0 THEN 'no_valid_duration'
         WHEN NOT {ttft_valid} THEN 'no_valid_ttft'
         WHEN ttft * 1e6 > dur_us THEN 'ttft_gt_duration'
         WHEN ot <= 1 THEN 'ot_le_1'
         ELSE 'eligible' END AS tpot_reason
  FROM r
), u AS (
  SELECT *,
    {_bin(f"CASE WHEN {ttft_valid} THEN ttft END")} AS ttft_bin,
    {_bin("CASE WHEN dur_us >= 0 THEN dur_us / 1e6 END")} AS dur_bin,
    {_bin("CASE WHEN tpot_reason = 'eligible' THEN (dur_us / 1e6 - ttft) / (ot - 1) END")} AS tpot_bin,
    {_bin("CASE WHEN cons = 'ttft_gt_duration' THEN ttft - dur_us / 1e6 END")} AS excess_bin
  FROM t
)
SELECT {gid} AS gid, {", ".join(ALL_COLUMNS)}, count(*) AS n
FROM u
GROUP BY GROUPING SETS ({sets})
"""


def grouping_ids() -> dict[int, str]:
    """GROUPING() bitmask -> grouping-set name (bit set = column rolled up; first column is the most significant bit)."""
    out = {}
    k = len(ALL_COLUMNS)
    for name, cols in GROUPING_SETS.items():
        mask = 0
        for i, col in enumerate(ALL_COLUMNS):
            if col not in cols:
                mask |= 1 << (k - 1 - i)
        out[mask] = name
    return out


# ----------------------------------------------------------------------------- histogram quantiles

def bin_upper(b: int) -> float:
    if b == ZERO_BIN:
        return 0.0
    if b == NA_BIN:
        raise ValueError("NA bin has no value")
    return 10 ** ((b + 1) / 100)


def hist_quantiles(hist: Mapping[int, int] | Iterable[tuple[int, int]], qs: Sequence[float] = QUANTILES) -> dict[str, float | int | None]:
    """Order-statistic quantiles x_(ceil(q n)) from a log-binned histogram (bin upper edges)."""
    items = sorted((int(b), int(c)) for b, c in (hist.items() if isinstance(hist, Mapping) else hist) if b != NA_BIN and c > 0)
    n = sum(c for _, c in items)
    out: dict[str, float | int | None] = {"n": n}
    for q in qs:
        key = f"p{int(round(q * 100))}" if q * 100 == int(q * 100) else f"p{q * 100:g}"
        if n == 0:
            out[key] = None
            continue
        k = max(1, math.ceil(n * Fraction(str(q))))
        cum = 0
        for b, c in items:
            cum += c
            if cum >= k:
                out[key] = bin_upper(b)
                break
    return out


def mixture_quantiles(cell_hists: Mapping[str, Mapping[int, int]], weights: Mapping[str, float], qs: Sequence[float] = QUANTILES) -> dict[str, float | None]:
    """Quantiles of a direct-standardized mixture: sum_c w_c * (hist_c / n_c), over cells with n_c > 0.

    Weights are renormalized over cells present in both; the share of reference weight dropped is returned.
    """
    usable = {c: h for c, h in cell_hists.items() if sum(h.values()) > 0 and weights.get(c, 0) > 0}
    total_w = sum(weights.values())
    kept_w = sum(weights[c] for c in usable)
    out: dict[str, float | None] = {"dropped_reference_weight": (1 - kept_w / total_w) if total_w else None}
    if not usable:
        for q in qs:
            out[f"p{int(round(q * 100))}"] = None
        return out
    mass: dict[int, float] = {}
    for c, h in usable.items():
        nc = sum(h.values())
        for b, cnt in h.items():
            if b != NA_BIN:
                mass[b] = mass.get(b, 0.0) + weights[c] / kept_w * cnt / nc
    items = sorted(mass.items())
    for q in qs:
        cum = 0.0
        val = None
        for b, m in items:
            cum += m
            if cum >= q - 1e-12:
                val = bin_upper(b)
                break
        out[f"p{int(round(q * 100))}"] = val if val is not None else bin_upper(items[-1][0])
    return out


@dataclass(frozen=True)
class SourceBlock:
    window: str
    block_id: str
    path: str
    chute_id: str
    rehash_round: int
    start: datetime
    end: datetime
