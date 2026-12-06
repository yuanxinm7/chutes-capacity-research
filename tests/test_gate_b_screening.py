"""Synthetic, hand-checkable tests for Step 6 Gate B (no network).

A small 12-field trace fixture (two shards, one account repeated across shards,
hours and days) is scanned with the real aggregation SQL through DuckDB on local
files; every expected value below is computed by hand in the comments.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from fractions import Fraction
import hashlib
import json
from pathlib import Path
from urllib.parse import urlsplit

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import gate_b_execution as gx
from src import gate_b_screening as gb
from src import round_discovery as rd

ROOT = Path(__file__).resolve().parents[1]
W = datetime(1970, 1, 5)
W4 = W + timedelta(days=14)
H, D, US = timedelta(hours=1), timedelta(days=1), timedelta(microseconds=1)


# ---------------------------------------------------------------------------
# Fixture: rows (chute_id, user_id, round, started_at)
# ---------------------------------------------------------------------------

def fixture_rows():
    rows_shard0 = [
        ("A", "a1", 3, W - US),           # excluded: before the window
        ("A", "a1", 3, W),                # included: exactly the window start (hour 0)
        ("A", None, 3, W + timedelta(minutes=10)),   # null account (hour 0)
        ("C", None, 3, W + H),            # C has only invalid-account rows
        ("C", None, 3, W + H + timedelta(minutes=1)),
        ("A", "a2", 3, W + 2 * H),
        ("A", "a2", 3, W + 2 * H + timedelta(minutes=5)),
        ("A", "a2", 3, W + 2 * H + timedelta(minutes=9)),
        ("A", "a1", 2, W + 3 * H),        # excluded: other rehash round
        (None, "u9", 3, W + 5 * H),       # null chute
        ("  ", "u9", 3, W + 6 * H),       # blank chute
    ] + [("B", f"b{i:02d}", 3, W + 10 * H + timedelta(minutes=i)) for i in range(1, 13)] + [
        ("B", "b01", 3, W + 11 * H), ("B", "b01", 3, W + 11 * H + timedelta(minutes=1)),
    ]
    rows_shard1 = [
        ("A", "a1", 3, W + timedelta(minutes=30)),    # a1 again in hour 0, other shard
        ("A", "a1", 3, W + D + 5 * H), ("A", "a1", 3, W + D + 5 * H + timedelta(minutes=2)),
        ("A", "a3", 3, W + 3 * D),
        ("A", "   ", 3, W + 4 * D),       # blank account
        ("A", "a1", 3, W + 7 * D - US), ("A", "a1", 3, W + 7 * D - 2 * US),  # hour 167
        ("A", "a1", 3, W + 7 * D),        # excluded: exactly the window end
        ("D", "d1", 4, W4 + H), ("D", "d2", 4, W4 + 2 * H), ("D", "d1", 4, W4 + D),
    ]
    return rows_shard0, rows_shard1


def write_trace(path: Path, rows, row_group_size=4):
    rows = sorted(rows, key=lambda r: r[3])
    n = len(rows)
    table = pa.table({
        "invocation_id": pa.array(range(n), type=pa.int64()),
        "function_name": pa.array(["f"] * n),
        "chute_id": pa.array([r[0] for r in rows], type=pa.string()),
        "user_id": pa.array([r[1] for r in rows], type=pa.string()),
        "rehash_round": pa.array([r[2] for r in rows], type=pa.int32()),
        "instance_id": pa.array(["i"] * n),
        "started_at": pa.array([r[3] for r in rows], type=pa.timestamp("us")),
        "completed_at": pa.array([r[3] for r in rows], type=pa.timestamp("us")),
        "it": pa.array([1.0] * n, type=pa.float32()),
        "ot": pa.array([1.0] * n, type=pa.float32()),
        "ct": pa.array([None] * n, type=pa.float32()),
        "ttft": pa.array([0.1] * n, type=pa.float32()),
    })
    pq.write_table(table, path, row_group_size=row_group_size)


def row_groups_of(path: Path, shard: int) -> list[rd.RowGroup]:
    md = pq.read_metadata(path)
    names = [md.schema.column(i).name for i in range(md.num_columns)]
    out = []
    for i in range(md.num_row_groups):
        rg = md.row_group(i)
        cols = {names[j]: rg.column(j) for j in range(rg.num_columns)}
        ts, rr = cols["started_at"].statistics, cols["rehash_round"].statistics
        out.append(rd.RowGroup(shard, i, rg.num_rows, ts.min, ts.max, rr.min, rr.max, rr.null_count,
                               {n: c.total_compressed_size for n, c in cols.items()}))
    return out


def local_spec(paths: list[Path], start: datetime, number: int, budget=10**12):
    groups = rd.ordered([g for s, p in enumerate(paths) for g in row_groups_of(p, s)])
    end = start + timedelta(days=7)
    projection = rd.interval_projection(groups, start, end)
    members = rd.overlapping(groups, start, end)
    interior = [g for g in members if g.started_at_min >= start and g.started_at_max < end]
    return {
        "rehash_round": number,
        "window_start_inclusive": start.isoformat(sep=" "), "window_end_exclusive": end.isoformat(sep=" "),
        "shards": [{"shard": s, "path": p.name, "url": str(p), "num_row_groups": pq.read_metadata(p).num_row_groups} for s, p in enumerate(paths)],
        "row_groups": gx._row_group_table(groups, projection["row_group_keys"]),
        "row_group_count": projection["row_group_count"],
        "rows_in_overlapping_row_groups_upper_bound": sum(g.num_rows for g in members),
        "rows_in_interior_row_groups_lower_bound": sum(g.num_rows for g in interior),
        "exact_compressed_bytes_total": projection["exact_compressed_bytes_total"],
        "transfer_budget_bytes": budget, "machine_wide_interrupt_bytes": 10**15,
    }


def local_plan(tmp_path: Path, metadata_spec=None):
    s0, s1 = fixture_rows()
    p0, p1 = tmp_path / "train-00000.parquet", tmp_path / "train-00001.parquet"
    write_trace(p0, s0)
    write_trace(p1, s1)
    resources = dict(gx.RESOURCES, preflight_wait_seconds=0, preflight_max_wait_seconds=0, scan_timeout_seconds=600,
                     projected_temp_high_bytes=1, free_disk_margin_bytes=0, duckdb_temp_hard_bytes=10**10)
    return {
        "rounds": {"3": local_spec([p0, p1], W, 3), "4": local_spec([p0, p1], W4, 4)},
        "resources": resources,
        "expected_source_columns": gx.EXPECTED_SOURCE_COLUMNS,
        "execution_order": ["metadata", "round_3", "round_4", "report"],
        "dataset_repository": "example/data", "dataset_revision": "a" * 40,
        "paths_info_url": "https://huggingface.co/api/datasets/example/data/paths-info/" + "a" * 40,
        "metadata": metadata_spec,
    }


OK_GATE = lambda: ({"ac_power": True}, [])  # noqa: E731


def scan_local(tmp_path, number=3, plan=None, **kwargs):
    plan = plan or local_plan(tmp_path)
    unit = gx.Unit(tmp_path / f"round_{number}")
    events = gx.Events(tmp_path / "events.jsonl")
    kwargs = {"remote": False, "gate_reader": OK_GATE, "start_sampler": False, **kwargs}
    manifest = gx.run_scan(plan, "p" * 64, number, unit, events, **kwargs)
    return plan, unit, manifest


def paths_of(unit):
    return {n.removesuffix(".parquet"): str(unit.root / n) for n in gx.AGGREGATE_FILES}


# ---------------------------------------------------------------------------
# Scan, filtering, projection, validity buckets
# ---------------------------------------------------------------------------

def test_scan_filters_half_open_window_and_round_and_conserves_rows(tmp_path):
    plan, unit, manifest = scan_local(tmp_path)
    checks = manifest["checks"]
    # In-window round-3 rows: A 12, B 14, C 2, invalid chutes 2 = 30 (5 out-of-scope rows excluded).
    assert checks["in_window_invocation_rows"] == 30
    assert checks["invocation_rows_by_artifact"] == {"account_hour.parquet": 24, "invalid_account_hour.parquet": 4, "invalid_chute_hour.parquet": 2}
    assert checks["duckdb_profile_rows_scanned"] == 30
    assert checks["duckdb_profile_row_groups_scanned"] == plan["rounds"]["3"]["row_group_count"]
    assert manifest["review_items"] == []
    con = duckdb.connect()
    hours = con.execute(f"SELECT min(hour_start), max(hour_start) FROM read_parquet('{unit.root / 'account_hour.parquet'}')").fetchone()
    assert hours == (W, W + 167 * H)  # start included; end-1us included in hour 167; end excluded


def test_projection_reads_only_the_four_approved_fields(tmp_path):
    _, unit, manifest = scan_local(tmp_path)
    profile = json.loads((unit.root / "profile.json").read_text())
    projections = set()

    def walk(node):
        info = node.get("extra_info") or {}
        if info.get("Function") == "READ_PARQUET":
            value = info.get("Projections", [])
            projections.update([value] if isinstance(value, str) else value)
            for f in info.get("Filters", []) or []:
                assert all(col not in f for col in ("invocation_id", "it", "ot", "ct", "ttft", "instance_id", "function_name", "completed_at"))
        for child in node.get("children", []) or []:
            walk(child)

    for node in profile["operator"]:
        walk(node)
    assert projections and projections <= set(gx.FIELDS)
    sql_columns = {"chute_id", "user_id", "started_at", "rehash_round"}
    text = gx.aggregate_sql("[]")
    for other in set(gx.EXPECTED_SOURCE_COLUMNS) - sql_columns:
        assert other not in text


def test_invalid_identifiers_go_to_buckets_and_raw_values_are_not_retained(tmp_path):
    _, unit, _ = scan_local(tmp_path)
    ia = pq.read_table(unit.root / "invalid_account_hour.parquet").to_pylist()
    ic = pq.read_table(unit.root / "invalid_chute_hour.parquet").to_pylist()
    assert sorted((r["chute_id"], r["account_status"], r["invocation_rows"]) for r in ia) == [("A", "blank", 1), ("A", "null", 1), ("C", "null", 2)]
    assert sorted((r["chute_status"], r["account_status"]) for r in ic) == [("blank", "valid"), ("null", "valid")]
    for name in gx.AGGREGATE_FILES:
        table = pq.read_table(unit.root / name)
        for column in table.column_names:
            values = table[column].to_pylist()
            assert "   " not in values and "  " not in values and "u9" not in values
    assert not (unit.root / "tmp").exists()  # raw scan aggregate removed


def test_source_identity_checks_footers_against_plan(tmp_path):
    plan = local_plan(tmp_path)
    con = duckdb.connect()
    spec = plan["rounds"]["3"]
    result = gx.verify_source_identity(con, spec, plan)
    assert sum(s["column_chunks_verified"] for s in result["shards"]) == len(spec["row_groups"]) * 4
    spec["row_groups"][0]["compressed_bytes"]["user_id"] += 1
    with pytest.raises(gx.GateBStop, match="footer differs"):
        gx.verify_source_identity(con, spec, plan)


# ---------------------------------------------------------------------------
# Metrics: hand-computed values, two independent implementations
# ---------------------------------------------------------------------------

@pytest.fixture()
def metrics(tmp_path):
    _, unit, _ = scan_local(tmp_path)
    con = duckdb.connect()
    return gb.compute_metrics_duckdb(con, paths_of(unit), W), gb.compute_metrics_arrow(paths_of(unit), W)


def test_both_implementations_agree_exactly(metrics):
    primary, independent = metrics
    assert gb.compare_metrics(primary, independent) == []
    assert primary["duplicate_account_hour_keys"] == 0


def test_weekly_distinct_accounts_concentration_and_hhi(metrics):
    rows = metrics[0]["chutes"]
    a = rows["A"]
    # a1: 6 rows (two shards, hours 0, 29, 167), a2: 3, a3: 1 -> 3 accounts, not 1+1+1+1 (daily sum would be 5).
    assert a["distinct_valid_accounts"] == 3 and sum(a["daily_distinct_valid_accounts"]) == 5
    assert (a["valid_account_invocation_rows"], a["null_account_invocation_rows"], a["blank_account_invocation_rows"], a["observed_invocation_rows"]) == (10, 1, 1, 12)
    assert (a["largest_account_invocation_rows"], a["top10_account_invocation_rows"], a["top10_accounts_used"]) == (6, 10, 3)
    c = gb.concentration(a)
    assert c["largest_account_share"] == 0.6 and c["top10_account_share"] == 1.0
    assert c["hhi"] == pytest.approx((36 + 9 + 1) / 100) and c["effective_accounts"] == pytest.approx(100 / 46)
    b = rows["B"]
    # 12 accounts; b01 has 3 rows, the others 1 -> 14 rows; top-10 = 3 + 9 = 12.
    assert (b["distinct_valid_accounts"], b["valid_account_invocation_rows"], b["largest_account_invocation_rows"], b["top10_account_invocation_rows"]) == (12, 14, 3, 12)
    cb = gb.concentration(b)
    assert cb["hhi"] == pytest.approx(20 / 196) and cb["effective_accounts"] == pytest.approx(9.8)
    assert cb["concentration_denominator_rows"] == 14
    assert metrics[0]["invalid_chute_rows"] == {"blank/valid": 1, "null/valid": 1}


def test_undefined_concentration_for_chute_without_valid_accounts(metrics):
    row = metrics[0]["chutes"]["C"]
    assert row["distinct_valid_accounts"] == 0 and row["observed_invocation_rows"] == 2
    c = gb.concentration(row)
    assert c["concentration_defined"] is False and isinstance(c["hhi"], str)
    cls = gb.classify(row)
    assert cls["status"] == "not_qualified" and cls["near_threshold_categories"] == []
    assert cls["account_validity_uncertain"] is True


def test_complete_daily_and_hourly_grids_and_medians(metrics):
    a = metrics[0]["chutes"]["A"]
    assert a["daily_distinct_valid_accounts"] == [2, 1, 0, 1, 0, 0, 1]
    assert a["daily_observed_invocation_rows"] == [6, 2, 0, 1, 1, 0, 2]
    s = gb.daily_summary(a)
    assert s["median_daily_distinct_valid_accounts"] == 1  # ordinary median including zero days
    assert (s["min_daily_distinct_valid_accounts"], s["max_daily_distinct_valid_accounts"]) == (0, 2)
    assert s["all_seven_days_valid_account_rows"] is False and s["all_seven_days_observed_rows"] is False
    assert len(a["hourly_distinct_valid_accounts"]) == 168
    h = gb.hourly_diagnostics(a, W)
    assert h["zero_activity_hours"] == 163 and h["median_hourly_distinct_valid_accounts_midpoint"] == 0
    assert h["max_to_median_hourly_distinct_valid_accounts"] == "undefined (median zero)"
    assert h["share_of_observed_rows_in_busiest_24_individual_hours"] == 1.0


def test_busiest_hours_are_individual_hours_with_timestamp_tie_break():
    row = {"hourly_distinct_valid_accounts": [1] * 168, "hourly_observed_invocation_rows": [1] * 168}
    row["hourly_observed_invocation_rows"][100] = 5
    h = gb.hourly_diagnostics(row, W)
    chosen = h["busiest_24_individual_hours_by_observed_rows"]
    assert chosen[0] == W.isoformat(sep=" ") and (W + 100 * H).isoformat(sep=" ") in chosen
    assert chosen[-1] == (W + 100 * H).isoformat(sep=" ") and len(chosen) == 24  # hours 0-22 plus hour 100
    assert h["share_of_observed_rows_in_busiest_24_individual_hours"] == pytest.approx(28 / 172)
    assert h["median_hourly_distinct_valid_accounts_midpoint"] == 1 and h["max_to_median_hourly_distinct_valid_accounts"] == 1


def test_midpoint_and_order_statistic_medians_differ_when_middle_values_differ():
    accounts = [0] * 84 + [2] * 84
    h = gb.hourly_diagnostics({"hourly_distinct_valid_accounts": accounts, "hourly_observed_invocation_rows": accounts}, W)
    assert h["median_hourly_distinct_valid_accounts_midpoint"] == 1
    assert h["median_hourly_distinct_valid_accounts_order_statistic"] == 0
    assert h["max_to_median_hourly_distinct_valid_accounts"] == 2


# ---------------------------------------------------------------------------
# Thresholds, near-threshold, flags (synthetic metric rows)
# ---------------------------------------------------------------------------

def synthetic(accounts=10_000, valid=100_000, largest=20_000, top10=50_000, daily=(2_000,) * 7, invalid=0):
    return {"chute_id": "x", "distinct_valid_accounts": accounts, "valid_account_invocation_rows": valid,
            "largest_account_invocation_rows": largest, "top10_account_invocation_rows": top10,
            "invalid_account_invocation_rows": invalid, "observed_invocation_rows": valid + invalid,
            "daily_distinct_valid_accounts": list(daily), "daily_valid_account_invocation_rows": [1 if d else 0 for d in daily],
            "daily_observed_invocation_rows": [1] * 7, "sum_squared_account_invocation_rows": 1}


def test_primary_boundaries_are_inclusive_and_exact():
    assert gb.classify(synthetic())["status"] == "primary"  # every criterion exactly at its threshold
    assert gb.classify(synthetic(accounts=9_999))["status"] == "secondary"
    assert gb.classify(synthetic(largest=20_001))["status"] == "not_qualified"
    assert gb.classify(synthetic(top10=50_001))["status"] == "not_qualified"
    assert gb.classify(synthetic(daily=(1_999,) * 7))["status"] == "secondary"


def test_secondary_boundaries_and_primary_not_double_counted():
    cls = gb.classify(synthetic(accounts=5_000, daily=(1_000,) * 7))
    assert cls["status"] == "secondary" and cls["secondary"]["qualified"] and not cls["primary"]["qualified"]
    assert gb.classify(synthetic(accounts=4_999, daily=(1_000,) * 7))["status"] == "not_qualified"
    primary = gb.classify(synthetic())
    assert primary["status"] == "primary" and primary["near_threshold_categories"] == []


def test_ordinary_median_counts_zero_days():
    # Days: three zeros and four of 3,000: median is 3,000, but one zero day breaks coverage.
    cls = gb.classify(synthetic(daily=(0, 0, 0, 3_000, 3_000, 3_000, 3_000)))
    assert cls["coverage_all_seven_days_valid_account_rows"] is False and cls["status"] == "not_qualified"
    assert gb.daily_summary(synthetic(daily=(0, 0, 0, 0, 3_000, 3_000, 3_000)))["median_daily_distinct_valid_accounts"] == 0


def test_near_threshold_definition():
    near = gb.classify(synthetic(accounts=9_000, daily=(1_000,) * 7))  # primary: fails accounts (10% below) AND median -> two misses
    assert near["status"] == "secondary" and "primary" not in near["near_threshold_categories"]
    one = gb.classify(synthetic(accounts=9_000))
    assert one["status"] == "secondary" and one["near_threshold_categories"] == ["primary"]
    assert one["primary"]["near_threshold_criterion"] == "accounts"
    assert gb.classify(synthetic(accounts=8_999))["near_threshold_categories"] == []
    share = gb.classify(synthetic(largest=22_000))  # 22% = threshold * 1.1
    assert share["status"] == "not_qualified" and share["near_threshold_categories"] == ["primary", "secondary"]
    assert gb.classify(synthetic(largest=22_001))["near_threshold_categories"] == []
    assert gb.classify(synthetic(top10=55_000))["near_threshold_categories"] == ["primary", "secondary"]
    no_coverage = gb.classify(synthetic(accounts=9_000, daily=(2_000,) * 6 + (0,)))
    assert no_coverage["near_threshold_categories"] == []  # coverage failure is never a near miss


def test_invalid_account_flag_is_strictly_above_one_percent_and_separate_from_status():
    assert gb.classify(synthetic(valid=99_000, invalid=1_000, largest=1, top10=1))["account_validity_uncertain"] is False
    flagged = gb.classify(synthetic(valid=99_000, invalid=1_001, largest=1, top10=1))
    assert flagged["account_validity_uncertain"] is True and flagged["status"] == "primary"


def test_round1_calibration_profiles_remain_primary_under_exact_classifier():
    path = ROOT / gx.ROUND1_CALIBRATION["path"]
    if not path.exists():
        pytest.skip("round-1 calibration output not present")
    for half in json.loads(path.read_text())["halves"].values():
        row = synthetic(accounts=half["distinct_valid_accounts"], valid=half["valid_account_requests"],
                        largest=half["largest_account_requests"], top10=half["top10_requests"],
                        daily=half["daily_distinct_active_accounts"])
        assert gb.classify(row)["status"] == "primary"


def test_ranking_and_deterministic_tie_breaking():
    base = {"chutes": {}, "invalid_chute_rows": {}, "duplicate_account_hour_keys": 0}
    for chute, accounts, extra in [("b", 5, 0), ("a", 5, 0), ("c", 5, 3), ("d", 9, 0)]:
        row = gb._assemble(chute, gb.account_stats([1] * accounts + ([extra] if extra else [])), {}, [1] * 7, [1] * 7, [1] * 7, [0] * 168, [0] * 168, [0] * 168)
        row["daily_valid_account_invocation_rows"] = row["daily_observed_invocation_rows"] = [0] * 6 + [row["valid_account_invocation_rows"]]
        row["hourly_observed_invocation_rows"] = row["hourly_valid_account_invocation_rows"] = [0] * 167 + [row["valid_account_invocation_rows"]]
        base["chutes"][chute] = row
    ranked = gb.screen(base, W)["ranking"]
    # d: 9 accounts; c: 6 accounts; then a and b tie on accounts and rows -> chute_id ascending.
    assert [r["chute_id"] for r in ranked] == ["d", "c", "a", "b"]


def test_shortlist_includes_top10_and_all_qualifiers():
    chutes = {}
    for i in range(13):
        accounts = {11: 12_000, 12: 9_500}.get(i, 1 + i)  # c11 primary; c12 near-primary (ranked 2nd); others tiny
        row = gb._assemble(f"c{i:02d}", gb.account_stats([1] * accounts), {}, [accounts] * 7, [1] * 7, [1] * 7, [0] * 168, [0] * 168, [1] * 168)
        chutes[row["chute_id"]] = row
    result = gb.screen({"chutes": chutes, "invalid_chute_rows": {}, "duplicate_account_hour_keys": 0}, W)
    ranked = [r["chute_id"] for r in result["ranking"]]
    assert ranked[:3] == ["c11", "c12", "c10"]
    assert result["ranking"][0]["classification"]["status"] == "primary"
    assert result["ranking"][1]["classification"]["status"] == "secondary"
    assert result["ranking"][1]["classification"]["near_threshold_categories"] == ["primary"]
    assert result["shortlist"] == ranked[:10] and set(result["shortlist_hourly_diagnostics"]) == set(ranked[:10])
    assert result["counts"] == {"observed_chute_ids": 13, "primary": 1, "secondary": 1, "near_threshold": 1,
                                "account_validity_uncertain": 0, "concentration_undefined": 0}


def test_shortlist_extends_beyond_top10_for_lower_ranked_qualifiers():
    chutes = {}
    for i in range(12):
        accounts = 20_000 - i
        row = gb._assemble(f"c{i:02d}", gb.account_stats([1] * accounts), {}, [5_000] * 7, [1] * 7, [1] * 7, [0] * 168, [0] * 168, [1] * 168)
        chutes[row["chute_id"]] = row
    result = gb.screen({"chutes": chutes, "invalid_chute_rows": {}, "duplicate_account_hour_keys": 0}, W)
    assert len(result["shortlist"]) == 12  # top 10 plus two lower-ranked primary qualifiers
    assert result["counts"]["primary"] == 12


# ---------------------------------------------------------------------------
# Metadata matching
# ---------------------------------------------------------------------------

def test_metadata_matching_reports_unmatched_ambiguous_and_shared_names():
    records = [{"chute_id": "m1", "name": "same/model", "supported_gpus": "['h200']"},
               {"chute_id": "m2", "name": "same/model", "supported_gpus": "['b200']"},
               {"chute_id": "dup", "name": "x", "supported_gpus": None}, {"chute_id": "dup", "name": "y", "supported_gpus": None},
               {"chute_id": None, "name": "z", "supported_gpus": None},
               {"chute_id": gb.MOTIVATING_CHUTE_ID, "name": "deepseek-ai/DeepSeek-V3-0324", "supported_gpus": "['h200']"},
               {"chute_id": "de510462-c319-543b-9c67-00bcf807d2a7", "name": "renamed/model", "supported_gpus": None}]
    index = gb.metadata_index(records)
    assert index["null_key_rows"] == 1 and index["duplicate_keys"] == ["dup"]
    out = gb.match_metadata(["m1", "m2", "dup", "zz", gb.MOTIVATING_CHUTE_ID, "de510462-c319-543b-9c67-00bcf807d2a7"], index, "prov")
    assert out["m1"]["metadata_status"] == "matched" and out["m1"]["other_observed_chute_ids_with_same_name"] == ["m2"]
    assert out["m1"]["service_type_status"] == "unverified"  # never inferred from the name
    assert out["dup"]["metadata_status"] == "ambiguous_duplicate_key" and out["dup"]["model_name"] is None
    assert out["dup"]["candidate_names"] == ["x", "y"]
    assert out["zz"]["metadata_status"] == "unmatched"
    assert out[gb.MOTIVATING_CHUTE_ID]["service_type_status"] == "text_generation_verified_step_1_4d"
    assert out["de510462-c319-543b-9c67-00bcf807d2a7"]["service_type_status"] == "unverified"  # name differs from prior evidence


# ---------------------------------------------------------------------------
# Subdivisions
# ---------------------------------------------------------------------------

def test_merging_time_subdivisions_reproduces_whole_window_metrics(tmp_path):
    plan, unit, _ = scan_local(tmp_path)
    con = duckdb.connect()
    whole = gb.compute_metrics_duckdb(con, paths_of(unit), W)
    parts = tmp_path / "parts"
    parts.mkdir()
    merged = {}
    for name in gx.AGGREGATE_FILES:
        src = unit.root / name
        first = f"SELECT * FROM read_parquet('{src}') WHERE hour_start < TIMESTAMP '{W + 3 * D}'"
        second = f"SELECT * FROM read_parquet('{src}') WHERE hour_start >= TIMESTAMP '{W + 3 * D}'"
        target = parts / name
        con.execute(f"COPY (({first}) UNION ALL ({second})) TO '{target}' (FORMAT PARQUET)")
        merged[name.removesuffix(".parquet")] = str(target)
    assert gb.compare_metrics(whole, gb.compute_metrics_duckdb(con, merged, W)) == []



# ---------------------------------------------------------------------------
# Safeguards, integrity, resumption
# ---------------------------------------------------------------------------

def test_monitor_interrupts_on_transfer_rss_and_pressure(tmp_path):
    res = dict(gx.RESOURCES)
    received = iter([0, 10, 2_000])
    m = gx.ScanMonitor(res, tmp_path, 1_000, rss_reader=lambda: 1, received_reader=lambda: next(received), pressure_reader=lambda: 1)
    m.check()
    assert m.reason is None
    with pytest.raises(gx.GateBStop) as stop:
        m.raise_if_tripped()
    assert stop.value.kind == "transfer_limit"
    m = gx.ScanMonitor(res, tmp_path, 10**12, rss_reader=lambda: 7 * gx.GIB, received_reader=lambda: 0, pressure_reader=lambda: 1)
    with pytest.raises(gx.GateBStop, match="RSS"):
        m.raise_if_tripped()
    m = gx.ScanMonitor(res, tmp_path, 10**12, rss_reader=lambda: 1, received_reader=lambda: 0, pressure_reader=lambda: 4)
    with pytest.raises(gx.GateBStop, match="pressure"):
        m.raise_if_tripped()


def test_http_budget_overrun_and_full_file_reads_stop_for_review(tmp_path):
    plan = local_plan(tmp_path)
    exact = plan["rounds"]["3"]["exact_compressed_bytes_total"]
    fake = [{"method": "GET", "url": "https://x/train-00000.parquet", "range": None, "status": "OK_200", "content_length": exact + 1}]
    plan["rounds"]["3"]["transfer_budget_bytes"] = exact
    with pytest.raises(gx.GateBStop) as stop:
        scan_local(tmp_path, plan=plan, http_log_reader=lambda c: fake)
    assert stop.value.kind == "review" and "budget" in str(stop.value) and "full-file" in str(stop.value)
    assert (tmp_path / "round_3" / "SCAN_COMPLETE.json").exists()  # aggregates kept for review, scan not repeated


def test_external_sampler_records_and_is_stopped_before_markers(tmp_path):
    import time

    _, unit, _ = scan_local(tmp_path, start_sampler=True)
    assert (unit.root / "telemetry.csv").read_text().splitlines()[0].startswith("unix_time,rss_bytes")
    size = (unit.root / "telemetry.csv").stat().st_size
    time.sleep(2.5)
    assert (unit.root / "telemetry.csv").stat().st_size == size  # sampler no longer writing


def test_machine_gate_waits_without_relaxing_then_stops(tmp_path):
    plan = local_plan(tmp_path)
    plan["resources"].update(preflight_wait_seconds=60, preflight_max_wait_seconds=120)
    unit, events = gx.Unit(tmp_path / "u"), gx.Events(tmp_path / "e.jsonl")
    states = iter([({"ac_power": False}, ["not on AC power"]), ({"ac_power": True}, [])])
    assert gx.machine_gate(plan, unit, events, gate_reader=lambda: next(states), sleep=lambda s: None) == {"ac_power": True}
    with pytest.raises(gx.GateBStop, match="not on AC power"):
        gx.machine_gate(plan, unit, events, gate_reader=lambda: ({}, ["not on AC power"]), sleep=lambda s: None)


def test_marker_detects_tampered_artifacts(tmp_path):
    _, unit, _ = scan_local(tmp_path)
    assert unit.verify_marker(unit.scan_complete, "p" * 64) is not None
    with pytest.raises(gx.GateBStop, match="different plan"):
        unit.verify_marker(unit.scan_complete, "q" * 64)
    with open(unit.root / "account_hour.parquet", "ab") as handle:
        handle.write(b"x")
    with pytest.raises(gx.GateBStop) as stop:
        unit.verify_marker(unit.scan_complete, "p" * 64)
    assert stop.value.kind == "artifact_integrity"


# --- metadata retrieval with a fake hub ------------------------------------

def metadata_bytes(tmp_path, rows=3):
    table = pa.table({"chute_id": pa.array([f"c{i}" for i in range(rows)]), "name": pa.array([f"n{i}" for i in range(rows)]),
                      "invocation_count": pa.array(range(rows), type=pa.int64()), "current_estimated_price": pa.array([0.5] * rows),
                      "supported_gpus": pa.array(["['h200']"] * rows)})
    path = tmp_path / "meta_src.parquet"
    pq.write_table(table, path)
    return path.read_bytes()


class Resp:
    def __init__(self, status, headers, body=b""):
        self.status, self.headers, self.body, self.pos = status, headers, body, 0

    def getcode(self):
        return self.status

    def read(self, n=-1):
        n = len(self.body) - self.pos if n is None or n < 0 else n
        chunk = self.body[self.pos:self.pos + n]
        self.pos += len(chunk)
        return chunk

    def close(self):
        pass


class MetaHub:
    def __init__(self, data, lfs=True, content_range=None, size=None):
        self.data, self.lfs, self.content_range, self.size = data, lfs, content_range, size
        self.log = []

    def __call__(self, request):
        url = request.full_url
        self.log.append((request.get_method(), urlsplit(url).hostname, request.get_header("Range")))
        if request.get_method() == "POST":
            entry = {"path": "data/chute_models.parquet", "type": "file", "size": self.size or len(self.data),
                     "oid": gx.git_blob_sha1(self.data)}
            if self.lfs:
                entry["lfs"] = {"oid": hashlib.sha256(self.data).hexdigest(), "size": len(self.data)}
            body = json.dumps([entry]).encode()
            return Resp(200, {"Content-Length": str(len(body))}, body)
        if urlsplit(url).hostname == "huggingface.co":
            return Resp(302, {"Location": "https://us.aws.cdn.hf.co/x/chute_models.parquet?Signature=s"})
        start, end = (int(x) for x in request.get_header("Range").removeprefix("bytes=").split("-"))
        body = self.data[start:end + 1]
        cr = self.content_range or f"bytes {start}-{end}/{len(self.data)}"
        return Resp(206, {"Content-Range": cr, "Content-Length": str(len(body))}, body)


def metadata_plan(tmp_path, data):
    spec = dict(gx.METADATA_EXPECTATION, size_bytes=len(data), num_rows=3, transport_limits=gx.METADATA_TRANSPORT_LIMITS,
                url="https://huggingface.co/datasets/example/data/resolve/" + "a" * 40 + "/data/chute_models.parquet")
    return local_plan(tmp_path, spec)


@pytest.mark.parametrize("lfs", [True, False])
def test_metadata_retrieval_validates_range_identity_schema_and_budget(tmp_path, lfs):
    data = metadata_bytes(tmp_path)
    plan = metadata_plan(tmp_path, data)
    hub = MetaHub(data, lfs=lfs)
    record = gx.retrieve_metadata(plan, gx.Unit(tmp_path / "metadata"), open_request=hub)
    assert record["sha256"] == hashlib.sha256(data).hexdigest()
    assert record["identity_check"]["method"] == ("lfs_sha256" if lfs else "git_blob_sha1")
    assert record["transfer"]["application_requests"] == 2 and record["transfer"]["redirect_hops"] == 1
    assert record["transfer"]["response_body_bytes"] <= gx.BUDGETS["metadata"]
    assert record["content_range"] == f"bytes 0-{len(data) - 1}/{len(data)}"
    assert [m for m, _, _ in hub.log] == ["POST", "GET", "GET"]
    with pytest.raises(gx.GateBStop, match="earlier attempt"):  # no silent retry
        gx.retrieve_metadata(plan, gx.Unit(tmp_path / "metadata"), open_request=hub)


def test_metadata_discrepancies_stop(tmp_path):
    data = metadata_bytes(tmp_path)
    plan = metadata_plan(tmp_path, data)
    with pytest.raises(gx.GateBStop, match="size"):
        gx.retrieve_metadata(plan, gx.Unit(tmp_path / "m1"), open_request=MetaHub(data, size=len(data) + 1))
    with pytest.raises(gx.GateBStop, match="Content-Range"):
        gx.retrieve_metadata(plan, gx.Unit(tmp_path / "m2"), open_request=MetaHub(data, content_range="bytes 0-1/2"))
    plan["metadata"]["schema"] = [["chute_id", "string"]]
    with pytest.raises(gx.GateBStop) as stop:
        gx.retrieve_metadata(plan, gx.Unit(tmp_path / "m3"), open_request=MetaHub(data))
    assert stop.value.kind == "metadata_discrepancy"


# --- durable completion and compatible resumption ----------------------------

def test_run_all_completes_then_resumes_without_rescanning(tmp_path, monkeypatch):
    if not (ROOT / gx.ROUND1_CALIBRATION["path"]).exists():
        pytest.skip("round-1 calibration output not present")
    data = metadata_bytes(tmp_path)
    plan = metadata_plan(tmp_path, data)
    run_dir = tmp_path / "run"
    kwargs = {"remote": False, "gate_reader": OK_GATE, "start_sampler": False}
    report = gx.run_all(plan, "p" * 64, run_dir, open_request=MetaHub(data), **kwargs)
    assert report["rounds"]["3"]["counts"]["observed_chute_ids"] == 3 and report["rounds"]["4"]["counts"]["observed_chute_ids"] == 1
    assert report["rounds"]["3"]["totals"]["in_window_invocation_rows"] == 30
    assert report["rounds"]["3"]["validation"]["passed"] is True
    assert [r["chute_id"] for r in report["rounds"]["3"]["top10"]] == ["B", "A", "C"]
    assert pq.read_table(run_dir / "report" / "ranking_round_3.parquet").num_rows == 3
    calls = []
    monkeypatch.setattr(gx, "run_scan", lambda *a, **k: calls.append(a))
    monkeypatch.setattr(gx, "retrieve_metadata", lambda *a, **k: calls.append(a))
    gx.run_all(plan, "p" * 64, run_dir, **kwargs)
    assert calls == []  # verified completed units are reused; nothing remote is repeated


def test_incomplete_remote_attempt_and_previous_stop_require_review(tmp_path):
    data = metadata_bytes(tmp_path)
    plan = metadata_plan(tmp_path, data)
    run_dir = tmp_path / "run"
    unit = gx.Unit(run_dir / "round_3")
    gx.write_json(unit.started, {"plan_sha256": "p" * 64})
    kwargs = {"remote": False, "gate_reader": OK_GATE, "start_sampler": False}
    with pytest.raises(gx.GateBStop) as stop:
        gx.run_all(plan, "p" * 64, run_dir, open_request=MetaHub(data), **kwargs)
    assert stop.value.kind == "retry_requires_approval"
    assert (run_dir / "round_3" / "STOPPED.json").exists()
    with pytest.raises(gx.GateBStop) as again:
        gx.run_all(plan, "p" * 64, run_dir, open_request=MetaHub(data), **kwargs)
    assert again.value.kind == "previous_stop"
    assert json.loads((run_dir / "run_status.json").read_text())["state"] == "stopped"


# --- plan regression against the real local Gate A metadata ------------------

def test_plan_reproduces_the_approved_windows_from_gate_a_metadata():
    if not (ROOT / gx.GATE_A["run_directory"] / "analysis.json").exists():
        pytest.skip("Gate A outputs not present")
    plan = gx.build_plan(ROOT, None)
    r3, r4 = plan["rounds"]["3"], plan["rounds"]["4"]
    assert (r3["row_group_count"], r3["exact_compressed_bytes_total"], r3["row_group_ranges"]) == (161, 619_118_172, {"21": "73-135", "22": "0-97"})
    assert (r4["row_group_count"], r4["exact_compressed_bytes_total"], r4["row_group_ranges"]) == (111, 431_192_859, {"34": "66-135", "35": "0-40"})
    assert r3["rows_in_overlapping_row_groups_upper_bound"] == 161_236_903 and r4["rows_in_overlapping_row_groups_upper_bound"] == 111_163_184
    assert r3["reserved_baseline_not_acquired"] == ["1970-05-24 00:00:00", "1970-06-21 00:00:00"]
    assert plan["budgets"]["total_new_gate_b"] == 1_650_250_000
    assert r3["machine_wide_interrupt_bytes"] == 900_000_000 and r4["machine_wide_interrupt_bytes"] == 650_000_000
    assert r3["expected_http_bytes_high"] < r3["machine_wide_interrupt_bytes"] < r3["transfer_budget_bytes"]
    assert r4["expected_http_bytes_high"] < r4["machine_wide_interrupt_bytes"] < r4["transfer_budget_bytes"]
    assert all(s["url"].endswith("?download=true") for s in r3["shards"] + r4["shards"])
    assert r3["rows_in_interior_row_groups_lower_bound"] < r3["rows_in_overlapping_row_groups_upper_bound"]


def test_preservation_snapshot_detects_changes(tmp_path):
    (tmp_path / "outputs").mkdir()
    (tmp_path / "outputs" / "a.json").write_text("1")
    before = gx.preservation_snapshot(tmp_path)
    (tmp_path / "outputs" / "a.json").write_text("2")
    (tmp_path / "outputs" / "b.json").write_text("3")
    result = gx.compare_snapshot(before, gx.preservation_snapshot(tmp_path))
    assert result["changed"] == ["outputs/a.json"] and result["added_since_snapshot"] == ["outputs/b.json"] and not result["preserved"]
