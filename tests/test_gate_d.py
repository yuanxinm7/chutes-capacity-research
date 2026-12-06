"""Synthetic tests for Step 6 Gate D (provenance helpers, B2 reuse, concentration and conservation)."""

from __future__ import annotations

import dataclasses
import json
from datetime import timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from src import blockwise_extraction as bx
from src import gate_d
from src import gate_d_reports as rep
from src.round2_filtering import run_b2
from tests.test_round2_filtering import ROWS_DAY1, ROWS_DAY2, T0, write_source

CHUTE = "chute-x"


def test_concentration_hand_checked():
    c = rep.concentration({"a": 6, "b": 3, "c": 1, "d": 0})
    assert c["accounts_in_population"] == 4 and c["accounts_with_positive_total"] == 3 and c["accounts_with_zero_total"] == 1
    assert c["denominator_total"] == 10
    assert c["top1_share"] == pytest.approx(0.6) and c["top5_share"] == 1.0 and c["top100_share"] == 1.0
    assert c["hhi_exact"] == "23/50" and c["hhi"] == pytest.approx(0.46)
    assert c["effective_accounts"] == pytest.approx(1 / 0.46)
    assert c["accounts_for_50pct"] == 1 and c["accounts_for_90pct"] == 2
    assert [t["user_id"] for t in c["top_identities"]] == ["a", "b", "c"]
    assert c["positive_total_distribution"]["p50"] == 3 and c["positive_total_distribution"]["max"] == 6


def test_concentration_ties_zero_and_negative():
    tie = rep.concentration({"z": 5, "a": 5})
    assert [t["user_id"] for t in tie["top_identities"]] == ["a", "z"]
    assert tie["effective_accounts"] == pytest.approx(2.0)
    empty = rep.concentration({"a": 0, "b": 0})
    assert empty["denominator_total"] == 0 and empty["top1_share"] is None and empty["hhi"] is None and empty["accounts_with_zero_total"] == 2
    with pytest.raises(ValueError):
        rep.concentration({"a": -1})
    single = rep.concentration({"only": 7})
    assert single["hhi"] == 1.0 and single["effective_accounts"] == 1.0


def test_p99_index_and_overlap_and_median():
    assert rep.p99_index(10_080) == 9980 and rep.p99_index(20_160) == 19959
    assert rep.identity_overlap(["a", "b"], ["b", "c"]) == {"size_a": 2, "size_b": 2, "common": 1, "same_first": False}
    assert rep.median_int([3, 1, 2]) == 2 and rep.median_int([1, 2, 3, 4]) == 2.5 and rep.median_int([]) is None


def _fake_gate_c(root: Path, number: int = 3):
    run_dir = root / "outputs/step_6_gate_c/acquisition" / f"round_{number}"
    entries, shas, rows = [], {}, {}
    for i, block in enumerate(("b1", "b2")):
        start = T0 + timedelta(days=2 * i)
        directory = run_dir / bx.BLOCKS_DIRECTORY / block
        directory.mkdir(parents=True)
        path = directory / bx.SOURCE_FILE
        write_source(path, ROWS_DAY1 + ROWS_DAY2, start, chute=CHUTE, rehash=number)
        sha, n = gate_d.sha256_file(path), pq.read_metadata(path).num_rows
        shas[block], rows[block] = sha, n
        manifest = {"artifact": {"sha256": sha, "num_rows": n}, "block": {"start_inclusive": start.isoformat(sep=" "),
                    "end_exclusive": (start + timedelta(days=2)).isoformat(sep=" ")},
                    "validation": {"summary": {"it_valid_sum": None, "ot_valid_sum": None, "request_count": n}}}
        (directory / bx.MANIFEST_FILE).write_text(json.dumps(manifest))
        (directory / bx.MARKER_FILE).write_text("{}")
        entries.append({"block_id": block, "rows": n, "source_sha256": sha})
    total = sum(rows.values())
    (run_dir / "DATASET_COMPLETE.json").write_text(json.dumps({"blocks": entries, "plan_sha256": "p" * 64, "run_identity_sha256": "r" * 64,
                                                               "totals": {"request_count": total}}))
    cand = gate_d.Candidate(number, "rx", "m", CHUTE, (T0.isoformat(sep=" "), (T0 + timedelta(days=4)).isoformat(sep=" ")), 1,
                            total, 0, shas, rows, "")
    return {number: cand}, {number: {"plan_sha256": "p" * 64}}


def test_b2_config_reuse_runs_unchanged_filtering_and_conserves(tmp_path: Path):
    candidates, approved = _fake_gate_c(tmp_path)
    config = gate_d.build_b2_config(3, tmp_path, with_gate=False, candidates=candidates, approved=approved)
    assert config.rehash_round == 3 and config.chute_id == CHUTE and [b.block_id for b in config.blocks] == ["b1", "b2"]
    run_dir = tmp_path / "outputs/step_6_gate_d/filtering/round_3"
    result = run_b2(config, run_dir)
    assert result["state"] == "b2_complete"
    report = rep.conservation_report(config, run_dir, candidates=candidates)
    checks = dict(report["checks"])
    checks.pop("full_distinct_accounts_equals_gate_c")  # synthetic candidate records 0 expected accounts
    assert all(checks.values()), {k: v for k, v in checks.items() if not v}
    full = report["full_14d"]
    assert full["totals"]["offered_requests"] == 2 * len(ROWS_DAY1 + ROWS_DAY2)
    assert full["distinct_offered_valid_accounts"] == 6  # u2_a..u2_f; never the sum of block distinct counts (12)
    assert full["scenarios"]["primary_cap_131072"]["included_requests"] == 2 * 4  # 100, 200, 131072, 300 per block
    # restart reuses verified blocks
    assert run_b2(config, run_dir)["state"] == "b2_complete"


def test_b2_config_rejects_checksum_or_count_mismatch(tmp_path: Path):
    candidates, approved = _fake_gate_c(tmp_path)
    bad = {3: dataclasses.replace(candidates[3], block_sha256={"b1": "0" * 64, "b2": "0" * 64})}
    with pytest.raises(gate_d.GateDStop):
        gate_d.build_b2_config(3, tmp_path, with_gate=False, candidates=bad, approved=approved)
    wrong_total = {3: dataclasses.replace(candidates[3], expected_requests=1)}
    with pytest.raises(gate_d.GateDStop):
        gate_d.build_b2_config(3, tmp_path, with_gate=False, candidates=wrong_total, approved=approved)


def test_conservation_checks_detect_violation():
    block = {"totals": {"offered_requests": 5}, "minutes": 10, "combined_account_minute_rows": 2, "zero_offered_minutes": 1,
             "p99_order_statistic_index_one_based": 10, "distinct_offered_valid_accounts": 2, "scenarios": {}}
    full = {**block, "totals": {"offered_requests": 10}, "minutes": 20, "combined_account_minute_rows": 4, "zero_offered_minutes": 2,
            "p99_order_statistic_index_one_based": 20, "distinct_offered_valid_accounts": 3}
    days = [{"offered_requests": 10}]
    assert all(rep.conservation_checks([block, block], full, days, 10).values())
    broken = rep.conservation_checks([block, block], {**full, "totals": {"offered_requests": 11}}, days, 11)
    assert not broken["blocks_sum_to_full_totals"] and not broken["days_sum_to_full_totals"]
    assert not rep.conservation_checks([block, block], {**full, "distinct_offered_valid_accounts": 5}, days, 10)["distinct_full_not_greater_than_sum"]


def test_preservation_detects_change_and_skips_hashing_request_level_sources(tmp_path: Path):
    (tmp_path / "outputs").mkdir()
    keep = tmp_path / "outputs/a.json"
    keep.write_text("x")
    source = tmp_path / "outputs/step_2_request_level_source.parquet"
    source.write_bytes(b"abc")
    snapshot = {"outputs/a.json": [1, gate_d.sha256_file(keep)], "outputs/step_2_request_level_source.parquet": [3, "not-hashed"]}
    path = tmp_path / "snap.json"
    path.write_text(json.dumps(snapshot))
    ok = gate_d.verify_preservation(path, tmp_path)
    assert ok["unchanged"] and ok["size_only_request_level_sources"] == 1 and ok["hashed"] == 1
    keep.write_text("y")
    changed = gate_d.verify_preservation(path, tmp_path)
    assert changed["changed"] == ["outputs/a.json"] and not changed["unchanged"]
    keep.unlink()
    assert gate_d.verify_preservation(path, tmp_path)["missing"] == ["outputs/a.json"]


def test_zero_runs_and_hourly_steps():
    assert rep.longest_zero_run([1, 0, 0, 2, 0, 0, 0, 1]) == (3, 4)
    assert rep.longest_zero_run([1, 2]) == (0, None)
    steps = rep.hourly_steps([1] * 24 + [3] * 24)
    assert steps[0]["ratio"] == 3 and len(steps) == 1


def _rule(**over):
    base = dict(days=["d1", "d2", "d3"], daily_accounts=[100, 110, 105], daily_primary_it=[10, 12, 11], daily_top1_share=[0.2, 0.25, 0.22],
                daily_missing_rate=[0.01, 0.02, 0.015], half_accounts=(200, 210), hourly_accounts=[10] * 72, offered_minutes=[1] * 100,
                conservation_ok=True)
    base.update(over)
    return rep.evaluate_rule(**base)


def test_predeclared_rule_flags_each_condition():
    assert not _rule()["material"]
    assert _rule(daily_accounts=[100, 40, 41])["flags"][0]["test"] == "daily_distinct_offered_accounts"
    assert any(f["test"] == "daily_top1_primary_it_share" for f in _rule(daily_top1_share=[0.1, 0.5, 0.5])["flags"])
    assert any(f["test"] == "half_distinct_account_ratio" for f in _rule(half_accounts=(200, 100))["flags"])
    assert any(f["test"] == "hourly_account_step" for f in _rule(hourly_accounts=[10] * 36 + [30] * 36)["flags"])
    assert any(f["test"] == "zero_offered_run" for f in _rule(offered_minutes=[1] + [0] * 61 + [1])["flags"])
    assert any(f["test"] == "daily_jointly_missing_rate" and f["kind"] == "anomaly" for f in _rule(daily_missing_rate=[0.01, 0.2, 0.2])["flags"])
    assert _rule(conservation_ok=False)["material"]


def test_gate_d_randomization_specs_are_fixed():
    import importlib.util

    spec = importlib.util.spec_from_file_location("gd_rand", Path(__file__).resolve().parents[1] / "scripts" / "run_gate_d_randomization.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    r3, r4 = module.spec_for("r3"), module.spec_for("r4")
    assert (r3.master_seed, r4.master_seed) == (5301, 5401)
    assert r3.experiments == r4.experiments == ("whole_day", "top10_fixed", "random_minute", "within_week", "whole_day_cap163840")
    assert (r3.end - r3.start).days == (r4.end - r4.start).days == 14
    assert r3.regime is None and r3.dominant_account is None
    with pytest.raises(SystemExit):
        module.main(["run", "--candidate", "r3", "--target-draws", "150", "--confirm-approved-empirical-run"])
