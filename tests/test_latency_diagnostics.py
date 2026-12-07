"""Synthetic tests for the Step 10A latency diagnostics (src/latency_diagnostics.py).  No empirical data are read."""

from __future__ import annotations

from datetime import datetime, timedelta
import math
import random

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import latency_diagnostics as ld

CHUTE = "c-1"
START = datetime(1970, 1, 1)


def _row(i, fn="chat_stream", user="u1", it=100.0, ot=10.0, ttft=0.5, dur=2.0, minute=0, chute=CHUTE, rnd=1):
    s = START + timedelta(minutes=minute, seconds=1)
    return {"invocation_id": i, "function_name": fn, "chute_id": chute, "user_id": user, "rehash_round": rnd,
            "instance_id": "x", "started_at": s, "completed_at": None if dur is None else s + timedelta(seconds=dur),
            "it": it, "ot": ot, "ct": None, "ttft": ttft}


SCHEMA = pa.schema([("invocation_id", pa.int64()), ("function_name", pa.string()), ("chute_id", pa.string()),
                    ("user_id", pa.string()), ("rehash_round", pa.int32()), ("instance_id", pa.string()),
                    ("started_at", pa.timestamp("us")), ("completed_at", pa.timestamp("us")),
                    ("it", pa.float32()), ("ot", pa.float32()), ("ct", pa.float32()), ("ttft", pa.float32())])


def _run(tmp_path, rows, minutes=10, bands=None):
    path = tmp_path / "src.parquet"
    pq.write_table(pa.Table.from_pylist(rows, SCHEMA), path)
    con = duckdb.connect()
    grid = ld.minute_grid(START, START + timedelta(minutes=minutes))
    bands = bands or {m: "ordinary" for m in grid}
    con.register("b0", pa.table({"minute": pa.array(grid, pa.timestamp("us")), "band_in": [bands[m] for m in grid],
                                 "band_out": [bands[m] for m in grid]}))
    con.execute("CREATE TEMP TABLE bands AS SELECT * FROM b0")
    sql = ld.block_query(f"read_parquet('{path}')", CHUTE, 1, START, START + timedelta(minutes=minutes), "bands")
    out = con.execute(sql).to_arrow_table().to_pylist()
    names = ld.grouping_ids()
    for r in out:
        r["set"] = names[r["gid"]]
    return out


def _set(out, name):
    return [r for r in out if r["set"] == name]


def test_grouping_ids_unique_and_every_set_conserves(tmp_path):
    assert len(ld.grouping_ids()) == len(ld.GROUPING_SETS)
    rows = [_row(i, ot=float(i % 7), ttft=0.1 * i) for i in range(1, 40)]
    out = _run(tmp_path, rows)
    for name in ld.GROUPING_SETS:
        assert sum(r["n"] for r in _set(out, name)) == len(rows), name


def test_scope_excludes_other_chute_round_and_window(tmp_path):
    rows = [_row(1), _row(2, chute="other"), _row(3, rnd=2), _row(4, minute=10)]
    out = _run(tmp_path, rows)
    assert sum(r["n"] for r in _set(out, "availability")) == 1


def test_population_classes_buckets_and_statuses(tmp_path):
    rows = [
        _row(1, fn="chat", ttft=None),                       # nonstream, ttft missing
        _row(2, fn="get_models", it=None, ot=None, ttft=None, dur=None),
        _row(3, it=None, ot=None, ttft=None),                # missing tokens, completed present
        _row(4, it=131072.0),                                 # i5, included
        _row(5, it=131073.0),                                 # i6, input_above_cap
        _row(6, user="  "),                                   # invalid account
        _row(7, ttft=-1.0),                                   # negative ttft
        _row(8, ttft=0.0, dur=0.0),                           # zero / zero
        _row(9, dur=-1.0),                                    # negative duration
        _row(10, ttft=5.0, dur=2.0),                          # ttft > duration
        _row(11, it=1023.0, ot=1.0),                          # i0 / o1
        _row(12, it=1024.0, ot=4096.0),                       # i1 / o6
    ]
    out = _set(_run(tmp_path, rows), "availability")
    def find(**kw):
        return sum(r["n"] for r in out if all(r[k] == v for k, v in kw.items()))
    assert find(cls="nonstream") == 1 and find(cls="other") == 1 and find(cls="stream") == 10
    assert find(pop="missing_it_or_ot") == 2 and find(pop="input_above_cap", ib="i6") == 1
    assert find(pop="invalid_account") == 1 and find(pop="included", ib="i5") == 1
    assert find(ttft_st="negative") == 1 and find(ttft_st="zero") == 1 and find(dur_st="zero") == 1
    assert find(dur_st="negative") == 1 and find(dur_st="missing") == 1
    assert find(cons="ttft_gt_duration") == 1
    assert find(ib="i0", ob="o1") == 1 and find(ib="i1", ob="o6") == 1
    assert find(tpot_reason="not_stream") == 2 and find(tpot_reason="not_primary") == 3
    assert find(tpot_reason="no_valid_duration") == 1 and find(tpot_reason="no_valid_ttft") == 1
    assert find(tpot_reason="ttft_gt_duration") == 1 and find(tpot_reason="ot_le_1") == 1
    assert find(tpot_reason="eligible") == 3


def test_tpot_and_ttft_bins_match_definition(tmp_path):
    rows = [_row(1, ttft=0.5, dur=10.5, ot=101.0), _row(2, ttft=2.0, dur=4.0, ot=3.0)]
    out = _run(tmp_path, rows)
    tp = {r["tpot_bin"]: r["n"] for r in _set(out, "tpot_hist") if r["tpot_bin"] != ld.NA_BIN}
    exp = [math.floor(100 * math.log10(0.1)), math.floor(100 * math.log10(1.0))]
    assert sorted(tp) == sorted(exp)
    tt = {r["ttft_bin"] for r in _set(out, "ttft_hist")}
    assert tt == {math.floor(100 * math.log10(0.5)), math.floor(100 * math.log10(2.0))}
    ex = [r for r in _set(out, "excess_hist") if r["excess_bin"] != ld.NA_BIN]
    assert ex == []


def test_band_join_by_start_minute(tmp_path):
    grid = ld.minute_grid(START, START + timedelta(minutes=10))
    bands = {m: ("high" if i == 3 else "low") for i, m in enumerate(grid)}
    rows = [_row(1, minute=3), _row(2, minute=3), _row(3, minute=4)]
    out = _set(_run(tmp_path, rows, bands=bands), "availability")
    assert sum(r["n"] for r in out if r["band_in"] == "high") == 2
    assert sum(r["n"] for r in out if r["band_in"] == "low") == 1


def test_assign_bands_ranks_ties_and_sizes():
    n = 20160
    grid = ld.minute_grid(START, START + timedelta(minutes=n))
    rng = random.Random(1)
    vals = [float(rng.randint(0, 50)) for _ in range(n)]
    b = ld.assign_bands(grid, vals)
    counts = {k: sum(1 for v in b.values() if v == k) for k in ld.BANDS}
    assert counts["high"] == 202 and counts["ordinary"] == 10080 and counts["low"] == 2016
    order = sorted(range(n), key=lambda i: (-vals[i], grid[i]))
    assert all(b[grid[i]] == "high" for i in order[:202]) and b[grid[order[202]]] != "high"
    # ties broken by earlier minute
    tie = [datetime(1970, 1, 1, 0, k) for k in range(4)]
    assert ld.assign_bands(tie, [1.0] * 4) == {tie[0]: "high", tie[1]: "ordinary", tie[2]: "ordinary", tie[3]: "low"}
    with pytest.raises(ValueError):
        ld.assign_bands(tie, [1.0])


def test_hist_quantiles_order_statistic_and_resolution():
    rng = random.Random(7)
    xs = [rng.lognormvariate(0, 1.5) for _ in range(5000)] + [0.0] * 50
    hist = {}
    for x in xs:
        b = ld.ZERO_BIN if x == 0 else math.floor(100 * math.log10(x))
        hist[b] = hist.get(b, 0) + 1
    q = ld.hist_quantiles(hist)
    srt = sorted(xs)
    for key, p in (("p50", 0.5), ("p90", 0.9), ("p95", 0.95), ("p99", 0.99)):
        exact = srt[math.ceil(p * len(xs)) - 1]
        assert exact <= q[key] <= exact * 10 ** 0.01 + 1e-12
    assert q["n"] == len(xs)
    assert ld.hist_quantiles({ld.ZERO_BIN: 3})["p99"] == 0.0
    assert ld.hist_quantiles({})["p50"] is None


def test_mixture_quantiles_reweights_cells():
    a = {0: 100}       # values in bin 0 (1.0–1.023)
    b = {100: 100}     # values in bin 100 (10–10.23)
    m = ld.mixture_quantiles({"A": a, "B": b}, {"A": 0.9, "B": 0.1})
    assert m["p50"] == pytest.approx(10 ** 0.01) and m["p95"] == pytest.approx(10 ** 1.01)
    assert m["dropped_reference_weight"] == 0
    m2 = ld.mixture_quantiles({"A": a}, {"A": 0.5, "C": 0.5})
    assert m2["dropped_reference_weight"] == pytest.approx(0.5) and m2["p99"] == pytest.approx(10 ** 0.01)


def test_input_bucket_edges(tmp_path):
    vals = [0, 1023, 1024, 4095, 4096, 16383, 16384, 32767, 32768, 65535, 65536, 131072, 131073]
    exp = ["i0", "i0", "i1", "i1", "i2", "i2", "i3", "i3", "i4", "i4", "i5", "i5", "i6"]
    con = duckdb.connect()
    got = [con.execute(f"SELECT {ld.input_bucket_sql('x')} FROM (SELECT {v}::FLOAT AS x)").fetchone()[0] for v in vals]
    assert got == exp
    oexp = {0: "o0", 1: "o1", 2: "o2", 63: "o2", 64: "o3", 255: "o3", 256: "o4", 1023: "o4", 1024: "o5", 4095: "o5", 4096: "o6"}
    for v, e in oexp.items():
        assert con.execute(f"SELECT {ld.output_bucket_sql('x')} FROM (SELECT {v}::FLOAT AS x)").fetchone()[0] == e
    assert con.execute(f"SELECT {ld.input_bucket_sql('x')} FROM (SELECT NULL::FLOAT AS x)").fetchone()[0] == "na"
