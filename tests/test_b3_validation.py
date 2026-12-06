"""Synthetic tests of the independent B3 run validator (no empirical data are read)."""

from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path

import duckdb
import numpy as np
import pytest

from src import b3_validation as validation
from src import expanded_rotation as er
from src import process_sampler
from tests.test_expanded_rotation import ALL_42, config, spec, write_sources


def reference_from_sources(window: er.WindowSpec, sources: er.SourceFiles) -> validation.Reference:
    """An independent reference grid built with plain SQL over the synthetic sources."""
    layout = er.window_layout(window)
    con = duckdb.connect()
    where = f"minute_start >= {er._ts(window.start)} AND minute_start < {er._ts(window.end)}"
    minute = f"date_diff('minute', {er._ts(window.start)}, minute_start)"

    def grid(files, columns):
        vectors = {name: np.zeros(layout.minutes) for name in columns}
        select = ", ".join(f"sum({expression})::DOUBLE" for expression in columns.values())
        for row in con.execute(f"SELECT {minute}, {select} FROM read_parquet({er._files(files)}) WHERE {where} GROUP BY 1").fetchall():
            for k, name in enumerate(columns):
                vectors[name][row[0]] = row[k + 1]
        return vectors

    tokens = {"request_count": "request_count", "it_tokens_sum": "it_tokens_sum", "ot_tokens_sum": "ot_tokens_sum"}
    primary = grid(sources.primary, tokens) | grid(sources.offered, {
        "offered_request_count": "offered_request_count", "missing_token_request_count": "jointly_missing_it_ot_requests"})
    sensitivity = grid(sources.sensitivity, tokens)
    count = lambda files: con.execute(f"SELECT count(DISTINCT user_id) FROM read_parquet({er._files(files)}) WHERE {where}").fetchone()[0]  # noqa: E731
    reference = validation.Reference(
        grid={"primary": primary, "sensitivity": sensitivity},
        totals={s: {c: float(v.sum()) for c, v in g.items()} for s, g in (("primary", primary), ("sensitivity", sensitivity))},
        populations={"primary": count(sources.primary), "sensitivity": count(sources.sensitivity), "offered": count(sources.offered)},
        zero_minutes={"primary_workload": int((primary["request_count"] == 0).sum()), "offered": int((primary["offered_request_count"] == 0).sum())},
    )
    con.close()
    return reference


@pytest.mark.parametrize("days, experiments, regime_days, dominant", [
    (14, ("whole_day", "top10_fixed", "random_minute", "within_week", "regime_whole_day", "whole_day_cap163840"), 10, None),
    (42, ALL_42, 10, "u_dom"),
])
def test_validator_accepts_a_correct_run(tmp_path: Path, days, experiments, regime_days, dominant) -> None:
    sources = write_sources(tmp_path, days)
    window = spec(days, experiments, regime_days=regime_days, dominant=dominant)
    run_dir = tmp_path / "run"
    assert er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), run_dir, target_draws=4)["state"] == "completed"
    result = validation.validate_run(run_dir, window, sources, reference_from_sources(window, sources), expected_draws=4)
    assert result["ok"], result["failed"]
    bases = {item["basis"] for item in result["checks"]}
    assert {"identity", "runner_verification", "saved_vectors_vs_reference", "independent_statistics",
            "saved_vectors_vs_independent_subset_rotation", "algorithm_and_synthetic_tests"} <= bases
    names = {item["check"] for item in result["checks"]}
    assert "all_draws:offered_and_filtered_share_offsets" in names and "all_draws:whole_day_cap163840_matched_offsets" in names
    assert result["subset_sizes"]["between_cap_rows"] > 0 and result["subset_sizes"]["residual_rows"] > 0
    json.dumps(result, default=str)


def test_validator_rejects_wrong_seed_reference_and_missing_draws(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 14)
    window = spec(14, ("whole_day", "top10_fixed", "random_minute", "within_week", "whole_day_cap163840"))
    run_dir = tmp_path / "run"
    er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), run_dir, target_draws=3)
    reference = reference_from_sources(window, sources)
    # a different master seed (e.g. pilot versus research) is refused
    assert "window_seed_experiments" in validation.validate_run(run_dir, replace(window, master_seed=1), sources, reference, expected_draws=3)["failed"]
    # a reference total that disagrees is detected in every draw
    totals = {s: dict(v) for s, v in reference.totals.items()}
    totals["primary"]["ot_tokens_sum"] += 1
    failed = validation.validate_run(run_dir, window, sources, replace(reference, totals=totals), expected_draws=3)["failed"]
    assert "all_draws:global_conservation_vs_reference_totals" in failed
    # more draws expected than completed
    assert "checkpoints_verified" in validation.validate_run(run_dir, window, sources, reference, expected_draws=4)["failed"]


def test_subset_rotation_checks_are_sensitive_to_the_offsets(tmp_path: Path, monkeypatch) -> None:
    """With the wrong draw's offsets, only the independent subset-rotation checks fail."""
    sources = write_sources(tmp_path, 42)
    window = spec(42, ALL_42, regime_days=10, dominant="u_dom")
    run_dir = tmp_path / "run"
    er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), run_dir, target_draws=2)
    reference = reference_from_sources(window, sources)
    original = er.make_offsets
    monkeypatch.setattr(validation.er, "make_offsets",
                        lambda order, *, draw_index, **kw: original(order, draw_index=1 - draw_index, **kw))
    result = validation.validate_run(run_dir, window, sources, reference, expected_draws=2)
    failed = set(result["failed"])
    assert {"all_draws:offered_and_filtered_share_offsets", "all_draws:whole_day_cap163840_matched_offsets",
            "all_draws:regime_whole_day_cap163840_matched_offsets", "all_draws:dominant_fixed_whole_day_behavior",
            "all_draws:dominant_fixed_regime_whole_day_behavior"} <= failed
    bases = {item["basis"] for item in result["checks"] if not item["ok"]}
    assert bases == {"saved_vectors_vs_independent_subset_rotation"}


def test_p99_order_statistic_and_sampler_summary(tmp_path: Path) -> None:
    values = np.arange(1, 10_081, dtype=float)
    assert validation.p99(values) == 9_980.0
    csv_path = tmp_path / "t.csv"
    csv_path.write_text(",".join(process_sampler.FIELDS) + "\n1.0,10,1,500,0,0\n3.0,30,2,400,5,7\n")
    summary = process_sampler.summarize(csv_path)
    assert summary == {"samples": 2, "duration_seconds": 2.0, "peak_rss_bytes": 30.0, "max_pressure_level": 2.0,
                       "min_available_bytes": 400.0, "max_swap_used_mib": 5.0, "peak_temp_bytes": 7.0}
    assert process_sampler.directory_bytes(tmp_path / "missing") == 0
