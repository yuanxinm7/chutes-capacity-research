"""Synthetic validation of the Step 5 B3a expanded-window rotation engine.

No empirical data are read.  Fixtures are tiny synthetic block derivatives
with the B2 column names, short synthetic "days", nested account populations
(primary within sensitivity within offered), offered-only accounts, rows
outside the window, and integer-valued token sums above 2**32.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
import importlib.util
import json
import math
from pathlib import Path
import random
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import b3_convergence as conv
from src import checkpointed_rotation as runner
from src import dataset_catalog as catalog
from src import expanded_rotation as er

REPOSITORY = Path(__file__).resolve().parents[1]
START = datetime(1970, 3, 21)
DAY = 6  # synthetic minutes per day
ROUND1_FINGERPRINT = "da7e62d50eca39a74ce2d3d5685e923e2fadb9ed1097156adb8b7a0ccb12b9e8"
ALL_42 = ("whole_day", "within_week", "regime_whole_day", "dominant_fixed_whole_day",
          "dominant_fixed_regime_whole_day", "whole_day_cap163840", "regime_whole_day_cap163840")


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _write(path: Path, columns: dict[str, list], types: dict[str, pa.DataType]) -> Path:
    pq.write_table(pa.table({name: pa.array(values, type=types[name]) for name, values in columns.items()}), path)
    return path


def write_sources(directory: Path, days: int, *, day: int = DAY, accounts: int = 12, seed: int = 7,
                  offered_only: int = 3, sensitivity_only: int = 2, blocks: int = 2,
                  dominant: str | None = "u_dom") -> er.SourceFiles:
    """Synthetic block files: offered = sensitivity requests + missing requests in every account-minute."""
    rng = random.Random(seed)
    total = days * day
    primary: dict[tuple[str, int], list[float]] = {}
    for account in range(accounts):
        user = f"u{account:03d}"
        for minute in rng.sample(range(-2, total + 2), 6):  # includes rows outside the window
            primary[(user, minute)] = [rng.randint(1, 5), float(3_000_000_000_000 + rng.randint(0, 9_999)), float(rng.randint(0, 500))]
    if dominant:
        for minute in range(0, total, 1):
            if rng.random() < 0.9:
                primary[(dominant, minute)] = [rng.randint(5, 9), float(rng.randint(1_000, 9_000)), float(rng.randint(10, 90))]
    sensitivity = {key: list(value) for key, value in primary.items()}
    for key in rng.sample(sorted(primary), 5):  # requests between the caps for some primary accounts
        sensitivity[key][0] += 1
        sensitivity[key][1] += 140_000.0
        sensitivity[key][2] += 3.0
    for index in range(sensitivity_only):
        for minute in rng.sample(range(total), 2):
            sensitivity[(f"v{index:03d}", minute)] = [1, 150_000.0, float(rng.randint(1, 9))]
    offered: dict[tuple[str, int], list[int]] = {}
    for key, value in sensitivity.items():
        missing = rng.randint(0, 2)
        offered[key] = [int(value[0]) + missing, missing]
    for index in range(offered_only):
        for minute in rng.sample(range(total), 3):
            missing = rng.randint(1, 4)
            offered[(f"w{index:03d}", minute)] = [missing, missing]
    for key in rng.sample(sorted(primary), 3):  # missing-only minutes for eligible accounts
        moved = (key[0], (key[1] + 1) % total)
        if moved not in offered:
            offered[moved] = [2, 2]

    def block_of(minute: int) -> int:
        return min(blocks - 1, max(0, minute * blocks // total))

    files: dict[str, list[Path]] = {"primary": [], "sensitivity": [], "offered": []}
    token_types = {"user_id": pa.string(), "minute_start": pa.timestamp("us"), "request_count": pa.int64(),
                   "it_tokens_sum": pa.float64(), "ot_tokens_sum": pa.float64()}
    offered_types = {"user_id": pa.string(), "minute_start": pa.timestamp("us"), "offered_request_count": pa.int64(),
                     "jointly_missing_it_ot_requests": pa.int64()}
    for block in range(blocks):
        for kind, rows in (("primary", primary), ("sensitivity", sensitivity)):
            selected = sorted(key for key in rows if block_of(key[1]) == block)
            files[kind].append(_write(directory / f"{kind}_{block}.parquet", {
                "user_id": [key[0] for key in selected],
                "minute_start": [START + timedelta(minutes=key[1]) for key in selected],
                "request_count": [int(rows[key][0]) for key in selected],
                "it_tokens_sum": [rows[key][1] for key in selected],
                "ot_tokens_sum": [rows[key][2] for key in selected],
            }, token_types))
        selected = sorted(key for key in offered if block_of(key[1]) == block)
        files["offered"].append(_write(directory / f"offered_{block}.parquet", {
            "user_id": [key[0] for key in selected],
            "minute_start": [START + timedelta(minutes=key[1]) for key in selected],
            "offered_request_count": [offered[key][0] for key in selected],
            "jointly_missing_it_ot_requests": [offered[key][1] for key in selected],
        }, offered_types))
    return er.SourceFiles(tuple(files["primary"]), tuple(files["sensitivity"]), tuple(files["offered"]))


def regime(days_before: int, day: int = DAY) -> er.RegimePartition:
    first = START + timedelta(minutes=days_before * day)
    return er.RegimePartition(first, first + timedelta(minutes=day), "synthetic")


def spec(days: int, experiments: tuple[str, ...], *, day: int = DAY, regime_days: int | None = None,
         dominant: str | None = None, seed: int = 5201) -> er.WindowSpec:
    return er.WindowSpec("synthetic", START, START + timedelta(minutes=days * day), seed, experiments,
                         regime=None if regime_days is None else regime(regime_days, day),
                         dominant_account=dominant, day_minutes=day)


def connection() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET threads = 1")
    return con


def engine_with_identity(window: er.WindowSpec, sources: er.SourceFiles):
    engine = er.ExpandedRotationEngine(window, sources)
    con = connection()
    identity = engine.build_identity(con)
    return engine, con, identity


def records_by_key(records):
    return {(experiment, period): (vectors, metrics) for experiment, period, vectors, metrics in records}


def config(window: er.WindowSpec, sources: er.SourceFiles, **overrides) -> runner.RunnerConfig:
    base = runner.RunnerConfig(
        derivative_path=sources.primary[0], window_start=window.start, window_end=window.end,
        master_seed=window.master_seed, day_minutes=window.day_minutes, sample_interval_seconds=0.05,
        heartbeat_interval_seconds=0.1, crash_diagnostics=False, install_signal_handlers=False,
    )
    return replace(base, **overrides)


def account_mapping(engine, con, offsets, transform, fixed, files, columns=("request_count", "it_tokens_sum")):
    """Per account-minute original and mapped minute index (test-only helper)."""
    engine._register_offsets(con, offsets)
    mapped = er.mapped_index_sql(transform, fixed, engine.layout)
    return con.execute(
        f"""SELECT user_id, minute_index, {mapped} AS mapped, {columns[0]}, {columns[1]} FROM (
              SELECT date_diff('minute', {er._ts(engine.spec.start)}, s.minute_start) AS minute_index,
                     s.{columns[0]}, s.{columns[1]}, o.*
              FROM read_parquet({er._files(files)}) s JOIN b3_offsets o USING (user_id)
              WHERE s.minute_start >= {er._ts(engine.spec.start)} AND s.minute_start < {er._ts(engine.spec.end)})"""
    ).fetchall()


# ---------------------------------------------------------------------------
# Round-1 reproduction and toy example
# ---------------------------------------------------------------------------


def test_round1_fingerprint_is_unchanged() -> None:
    assert runner.implementation_fingerprint() == ROUND1_FINGERPRINT


def test_fourteen_day_experiments_reproduce_round1_algorithm_exactly(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 14, dominant=None)
    window = spec(14, ("whole_day", "top10_fixed", "random_minute", "within_week"))
    engine, con, identity = engine_with_identity(window, sources)
    # Round-1 reference: one derivative of exactly the window's primary rows.
    single = tmp_path / "round1.parquet"
    con.execute(f"""COPY (SELECT * FROM read_parquet({er._files(sources.primary)})
                    WHERE minute_start >= {er._ts(window.start)} AND minute_start < {er._ts(window.end)})
                    TO '{single}' (FORMAT PARQUET)""")
    summary, order, top = catalog.summarize_account_minute_derivative(str(single), con)
    assert engine.account_order[: len(order)] == order  # tier 0 is the round-1 ordering
    assert identity["account_ordering"]["tier_counts"]["offered_only"] == 3
    assert tuple(item["user_id"] for item in identity["top10_primary_input_accounts"]) == top
    for draw_index in (0, 3):
        reference = catalog.compute_account_rotation_draw(
            str(single), window.start, window.end, con, summary=summary, account_order=order,
            top_input_accounts=top, master_seed=window.master_seed, draw_index=draw_index, day_minutes=DAY)
        ours = records_by_key(engine.compute_records(con, draw_index))
        for record in reference:
            vectors, metrics = ours[(record.experiment, record.period)]
            assert tuple(vectors.request_count) == record.vector.request_counts
            assert tuple(vectors.it_tokens) == record.vector.input_tokens
            assert tuple(vectors.ot_tokens) == record.vector.output_tokens
            assert {name: metrics[name] for name in record.metrics} == record.metrics
    # Stream equality with the round-1 offset generator.
    offsets = er.make_offsets(order, master_seed=window.master_seed, draw_index=2, spec=window, layout=engine.layout)
    old = catalog.make_account_rotation_offsets(order, master_seed=window.master_seed, draw_index=2, day_minutes=DAY, days=14)
    assert offsets["whole_day"] == [item.whole_day_offset_minutes for item in old]
    assert offsets["within_day"] == [item.within_day_offset_minutes for item in old]
    assert offsets["first_half"] == [item.first_half_offset_minutes for item in old]
    assert offsets["second_half"] == [item.second_half_offset_minutes for item in old]


def test_hand_checkable_toy_mapping() -> None:
    window = spec(4, ("whole_day", "within_week", "regime_whole_day"), day=2, regime_days=1)
    with pytest.raises(ValueError):  # within-week needs whole weeks
        er.window_layout(window)
    window = spec(4, ("whole_day", "regime_whole_day"), day=2, regime_days=1)
    layout = er.window_layout(window)  # 8 minutes: pre [0,2), transition [2,4), post [4,8)
    con = connection()
    con.execute("CREATE TABLE t (minute_index BIGINT, off_whole_day BIGINT, off_regime_pre BIGINT, off_regime_post BIGINT, is_top10 BOOLEAN, is_dominant BOOLEAN)")
    con.execute("INSERT INTO t VALUES (1, 6, 0, 2, false, false), (3, 6, 0, 2, false, false), (5, 2, 0, 2, false, false), (7, 2, 0, 2, false, true)")
    whole = con.execute(f"SELECT {er.mapped_index_sql('whole_day', None, layout)} FROM t").fetchall()
    assert [row[0] for row in whole] == [7, 1, 7, 1]  # (1+6)%8, (3+6)%8, (5+2)%8, (7+2)%8
    regime_rows = con.execute(f"SELECT {er.mapped_index_sql('regime_whole_day', None, layout)} FROM t").fetchall()
    assert [row[0] for row in regime_rows] == [1, 3, 7, 5]  # pre stays (offset 0), transition fixed, post 4+((1+2)%4), 4+((3+2)%4)
    fixed = con.execute(f"SELECT {er.mapped_index_sql('regime_whole_day', 'dominant', layout)} FROM t").fetchall()
    assert [row[0] for row in fixed] == [1, 3, 7, 7]  # the dominant row (minute 7) is held


# ---------------------------------------------------------------------------
# Windows, weeks, p99
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("days", [3, 14, 21, 42])
def test_variable_window_lengths_conserve_and_rotate_whole_days(tmp_path: Path, days: int) -> None:
    sources = write_sources(tmp_path, days)
    window = spec(days, ("whole_day", "random_minute"))
    engine, con, identity = engine_with_identity(window, sources)
    offsets = er.make_offsets(engine.account_order, master_seed=window.master_seed, draw_index=1, spec=window, layout=engine.layout)
    assert set(offsets["whole_day"]) <= {k * DAY for k in range(days)}
    for user, original, mapped, *_ in account_mapping(engine, con, offsets, "whole_day", None, sources.primary):
        shift = offsets["whole_day"][engine.account_order.index(user)]
        assert mapped == (original + shift) % (days * DAY) and (mapped - original) % DAY == 0
    vectors, statistics = engine.compute_draw(con, identity, 1)
    assert er.validate_tables(vectors, statistics, draw_index=1, identity=identity)["full_vector_conservation"] == "exact"


def test_six_week_rotation_keeps_each_row_in_its_week_and_preserves_weekly_totals(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 42)
    window = spec(42, ("within_week",))
    engine, con, identity = engine_with_identity(window, sources)
    assert er.needed_streams(window, engine.layout) == ("first_half", "second_half", "week_3", "week_4", "week_5", "week_6")
    offsets = er.make_offsets(engine.account_order, master_seed=window.master_seed, draw_index=4, spec=window, layout=engine.layout)
    week = 7 * DAY
    per_account = {}
    for user, original, mapped, requests, tokens in account_mapping(engine, con, offsets, "within_week", None, sources.primary):
        assert original // week == mapped // week
        assert (mapped - original) % DAY == 0
        key = (user, original // week)
        per_account.setdefault(key, [0, 0]); per_account[key][0] += requests
    records = records_by_key(engine.compute_records(con, 4))
    assert [period for (experiment, period) in records] == ["full"] + [f"week_{k}" for k in range(1, 7)]
    reference = identity["validation_reference"]["primary"]["period_totals"]
    for k in range(1, 7):
        vectors, _ = records[("within_week", f"week_{k}")]
        assert sum(vectors.request_count) == reference[f"week_{k}"]["request_count"]
        assert sum(vectors.offered_request_count) == reference[f"week_{k}"]["offered_request_count"]


@pytest.mark.parametrize("minutes, position", [(10_080, 9_980), (20_160, 19_959), (60_480, 59_876)])
def test_p99_order_statistic_and_busiest_set(minutes: int, position: int) -> None:
    values = list(range(1, minutes + 1))
    random.Random(1).shuffle(values)
    assert catalog.empirical_p99(values) == float(position)
    assert er.busiest_count(minutes) == math.ceil(minutes / 100)
    assert er.busiest_count(minutes) == {10_080: 101, 20_160: 202, 60_480: 605}[minutes]


def test_real_size_42_day_payload_layout_and_zero_minutes(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 42, day=1_440, accounts=6, dominant=None)
    window = er.WindowSpec("full", START, START + timedelta(days=42), 5242, ("whole_day", "within_week"))
    engine, con, identity = engine_with_identity(window, sources)
    vectors, statistics = engine.compute_draw(con, identity, 0)
    assert vectors.num_rows == 60_480 * 2 + 60_480  # two full vectors plus six weekly blocks
    full = statistics.to_pylist()[0]
    assert full["minutes"] == 60_480
    real_full = identity["real_statistics"][0]
    assert real_full["period"] == "full" and real_full["minutes"] == 60_480
    real = engine.real["primary"]
    assert real.request_count.count(0) > 60_000  # sparse fixture: zero-workload minutes are kept
    assert full["request_count_p99"] == catalog.empirical_p99(
        vectors.filter(pa.compute.equal(vectors.column("experiment"), "whole_day")).column("request_count").to_pylist())


# ---------------------------------------------------------------------------
# Regime preservation
# ---------------------------------------------------------------------------


def test_regime_partition_validation() -> None:
    assert er.window_layout(spec(14, ("regime_whole_day",), regime_days=10)).transition_range == (60, 66)
    with pytest.raises(ValueError):
        er.window_layout(spec(14, ("regime_whole_day",)))  # no partition
    bad = er.RegimePartition(START + timedelta(minutes=61), START + timedelta(minutes=67))
    with pytest.raises(ValueError):
        er.window_layout(replace(spec(14, ("regime_whole_day",)), regime=bad))  # not day aligned
    long = er.RegimePartition(START + timedelta(minutes=60), START + timedelta(minutes=72))
    with pytest.raises(ValueError):
        er.window_layout(replace(spec(14, ("regime_whole_day",)), regime=long))  # transition must be one day
    with pytest.raises(ValueError):
        er.window_layout(replace(spec(14, ("regime_whole_day",)), regime=regime(13)))  # empty post interval


@pytest.mark.parametrize("days, before", [(14, 10), (42, 10)])
def test_regime_rotation_fixes_transition_day_and_moves_nothing_across_intervals(tmp_path: Path, days: int, before: int) -> None:
    sources = write_sources(tmp_path, days)
    window = spec(days, ("regime_whole_day", "regime_whole_day_cap163840", "dominant_fixed_regime_whole_day"),
                  regime_days=before, dominant="u_dom")
    engine, con, identity = engine_with_identity(window, sources)
    first, last = engine.layout.transition_range
    offsets = er.make_offsets(engine.account_order, master_seed=window.master_seed, draw_index=2, spec=window, layout=engine.layout)
    assert set(offsets["regime_pre"]) <= {k * DAY for k in range(before)}
    assert set(offsets["regime_post"]) <= {k * DAY for k in range(days - before - 1)}

    def interval(index: int) -> str:
        return "pre" if index < first else "transition" if index < last else "post"

    totals_before, totals_after = {}, {}
    for files in (sources.primary, sources.sensitivity, sources.offered):
        assert con.execute(f"SELECT count(*) FROM read_parquet({er._files(files)})").fetchall()[0][0] > 0
    for user, original, mapped, requests, tokens in account_mapping(engine, con, offsets, "regime_whole_day", None, sources.primary):
        assert interval(original) == interval(mapped)
        if interval(original) == "transition":
            assert mapped == original
        assert (mapped - original) % DAY == 0
        totals_before[(user, interval(original))] = totals_before.get((user, interval(original)), 0) + requests
        totals_after[(user, interval(mapped))] = totals_after.get((user, interval(mapped)), 0) + requests
    assert totals_before == totals_after  # per-account, per-interval totals are exact
    records = records_by_key(engine.compute_records(con, 2))
    for name, scenario in (("regime_whole_day", "primary"), ("regime_whole_day_cap163840", "sensitivity"),
                           ("dominant_fixed_regime_whole_day", "primary")):
        vectors, metrics = records[(name, "full")]
        real = engine.real[scenario]
        assert vectors.request_count[first:last] == real.request_count[first:last]
        assert vectors.it_tokens[first:last] == real.it_tokens[first:last]
        if scenario == "primary":
            assert vectors.offered_request_count[first:last] == real.offered_request_count[first:last]
        for a, b in ((0, first), (last, engine.layout.minutes)):
            assert sum(vectors.request_count[a:b]) == sum(real.request_count[a:b])
            assert sum(vectors.ot_tokens[a:b]) == sum(real.ot_tokens[a:b])
        assert metrics["transition_day_input_tokens_max"] == max(real.it_tokens[first:last])
        assert metrics["top1pct_input_minutes_in_transition_day"] is not None
    vectors, statistics = engine.compute_draw(con, identity, 2)
    assert er.validate_tables(vectors, statistics, draw_index=2, identity=identity)["transition_day_fixed"] == "exact"


# ---------------------------------------------------------------------------
# Dominant account, offered-only accounts, matched scenarios
# ---------------------------------------------------------------------------


def test_dominant_account_is_held_and_all_others_share_the_unrestricted_offsets(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 42)
    window = spec(42, ("whole_day", "dominant_fixed_whole_day", "regime_whole_day", "dominant_fixed_regime_whole_day"),
                  regime_days=10, dominant="u_dom")
    engine, con, identity = engine_with_identity(window, sources)
    offsets = er.make_offsets(engine.account_order, master_seed=window.master_seed, draw_index=6, spec=window, layout=engine.layout)
    for transform in ("whole_day", "regime_whole_day"):
        offered_columns = ("offered_request_count", "jointly_missing_it_ot_requests")
        free = account_mapping(engine, con, offsets, transform, None, sources.offered, offered_columns)
        held = account_mapping(engine, con, offsets, transform, "dominant", sources.offered, offered_columns)
        for a, b in zip(sorted(free), sorted(held)):
            assert a[:2] == b[:2]
            assert b[2] == (b[1] if a[0] == "u_dom" else a[2])
    # The difference vector equals the dominant account's own real-minus-rotated vector.
    records = records_by_key(engine.compute_records(con, 6))
    dom_rows = [row for row in account_mapping(engine, con, offsets, "whole_day", None, sources.primary) if row[0] == "u_dom"]
    expected = [0] * engine.layout.minutes
    for _, original, mapped, requests, _ in dom_rows:
        expected[original] += requests
        expected[mapped] -= requests
    free_vec, held_vec = records[("whole_day", "full")][0], records[("dominant_fixed_whole_day", "full")][0]
    assert [h - f for h, f in zip(held_vec.request_count, free_vec.request_count)] == expected
    share = identity["dominant_account"]["intervals"]["full"]["primary"]
    total = identity["derivative_summaries"]["primary"]
    assert share["input_token_share"] == pytest.approx(share["account_input_tokens"] / total["input_tokens"])
    assert set(identity["dominant_account"]["intervals"]) == {"full", "pre_transition", "transition_day", "post_transition"}
    assert identity["dominant_account"]["primary_input_rank"] >= 1


def test_offered_only_accounts_do_not_change_filtered_draws_and_share_offsets(tmp_path: Path) -> None:
    window = spec(14, ("whole_day", "random_minute", "within_week", "whole_day_cap163840"))
    with_extra = write_sources(tmp_path / "a" if (tmp_path / "a").mkdir() is None else tmp_path, 14, offered_only=4)
    without = write_sources(tmp_path / "b" if (tmp_path / "b").mkdir() is None else tmp_path, 14, offered_only=0)
    first, con1, identity1 = engine_with_identity(window, with_extra)
    second, con2, identity2 = engine_with_identity(window, without)
    assert identity1["account_ordering"]["tier_sha256"]["primary"] == identity2["account_ordering"]["tier_sha256"]["primary"]
    assert identity1["account_ordering"]["tier_counts"]["offered_only"] == 4
    assert identity1["account_ordering"]["tier_counts"]["sensitivity_only"] == 2
    for draw_index in (0, 5):
        a = records_by_key(first.compute_records(con1, draw_index))
        b = records_by_key(second.compute_records(con2, draw_index))
        for key in a:
            assert a[key][0].request_count == b[key][0].request_count
            assert a[key][0].it_tokens == b[key][0].it_tokens
        # Shared offsets: with offered = sensitivity requests + missing, offered - missing must equal
        # the 163840-cap request vector of the matched whole-day draw (offered-only accounts are all missing).
        offered = a[("whole_day", "full")][0]
        sensitivity = a[("whole_day_cap163840", "full")][0]
        assert [o - m for o, m in zip(offered.offered_request_count, offered.missing_token_request_count)] == sensitivity.request_count
    summary = identity1["derivative_summaries"]
    assert summary["offered"]["distinct_accounts"] == summary["sensitivity"]["distinct_accounts"] + 4


def test_non_nested_populations_are_rejected(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 14)
    con = connection()
    narrowed = []
    for index, path in enumerate(sources.sensitivity):  # sensitivity drops one primary account
        target = tmp_path / f"narrow_{index}.parquet"
        con.execute(f"COPY (SELECT * FROM read_parquet('{path}') WHERE user_id <> 'u000') TO '{target}' (FORMAT PARQUET)")
        narrowed.append(target)
    bad = er.SourceFiles(sources.primary, tuple(narrowed), sources.offered)
    with pytest.raises(RuntimeError, match="nested"):
        engine_with_identity(spec(14, ("whole_day",)), bad)


# ---------------------------------------------------------------------------
# Conservation, integer precision, integrity
# ---------------------------------------------------------------------------


def test_validation_rejects_any_tampered_value(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 14)
    window = spec(14, ("whole_day", "within_week", "regime_whole_day", "whole_day_cap163840"), regime_days=10)
    engine, con, identity = engine_with_identity(window, sources)
    vectors, statistics = engine.compute_draw(con, identity, 0)
    er.validate_tables(vectors, statistics, draw_index=0, identity=identity)
    for column, row, value in (("request_count", 3, 99), ("it_tokens_sum", 0, 1.0), ("offered_request_count", 5, 7)):
        values = vectors.column(column).to_pylist()
        values[row] = (values[row] or 0) + value
        tampered = vectors.set_column(vectors.schema.get_field_index(column), column, pa.array(values, type=vectors.schema.field(column).type))
        with pytest.raises(runner.CheckpointValidationError):
            er.validate_tables(tampered, statistics, draw_index=0, identity=identity)
    # Moving workload across the regime boundary keeps global totals but breaks the interval checks.
    # (A move inside one period that leaves every statistic unchanged is not detectable from aggregates;
    # file checksums protect committed checkpoints against that.)
    experiments = vectors.column("experiment").to_pylist()
    periods = vectors.column("period").to_pylist()
    rows = [i for i, (e, p) in enumerate(zip(experiments, periods)) if e == "regime_whole_day" and p == "full"]
    values = vectors.column("request_count").to_pylist()
    values[rows[0]] += 1
    values[rows[-1]] -= 1
    shifted = vectors.set_column(4, "request_count", pa.array(values, type=pa.int64()))
    with pytest.raises(runner.CheckpointValidationError):
        er.validate_tables(shifted, statistics, draw_index=0, identity=identity)


def test_integer_precision_safeguards(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 14)
    table = pq.read_table(sources.primary[0])
    fractional = table.set_column(3, "it_tokens_sum", pa.array([value + 0.5 for value in table.column(3).to_pylist()]))
    pq.write_table(fractional, sources.primary[0])
    with pytest.raises(RuntimeError, match="non-negative integers"):
        engine_with_identity(spec(14, ("whole_day",)), sources)
    huge = table.set_column(3, "it_tokens_sum", pa.array([float(2**53)] * table.num_rows))
    pq.write_table(huge, sources.primary[0])
    with pytest.raises(RuntimeError, match="exact float64"):
        engine_with_identity(spec(14, ("whole_day",)), sources)


def test_checksum_and_projected_temp_guards(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 14)
    wrong = replace(sources, expected_sha256={str(sources.primary[0]): "0" * 64})
    with pytest.raises(runner.IncompatibleRunError):
        engine_with_identity(spec(14, ("whole_day",)), wrong)
    engine = er.ExpandedRotationEngine(spec(14, ("whole_day",)), sources, projected_temp_limit_bytes=1)
    with pytest.raises(RuntimeError, match="subdivision"):
        engine.build_identity(connection())


# ---------------------------------------------------------------------------
# Runner integration: resumption, integrity, resource stops
# ---------------------------------------------------------------------------


def _draw_bytes(run_directory: Path, draws: int) -> list[tuple[str, str]]:
    paths = runner.RunPaths(run_directory)
    return [(runner.sha256_file(paths.draw_directory(i) / runner.VECTOR_FILE),
             runner.sha256_file(paths.draw_directory(i) / runner.STATISTICS_FILE)) for i in range(draws)]


def test_checkpointed_runs_are_deterministic_resumable_and_reject_tampering(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 42)
    window = spec(42, ALL_42, regime_days=10, dominant="u_dom")
    reference = tmp_path / "reference"
    result = er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), reference, target_draws=3)
    assert result["state"] == "completed"
    assert (reference / er.REAL_VECTOR_FILE).is_file()
    batched = tmp_path / "batched"
    assert er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), batched, target_draws=3,
                  max_new_draws=1)["state"] == "stopped_resumable"
    assert er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), batched, target_draws=3,
                  draw_order=[2, 1, 0])["state"] == "completed"
    assert _draw_bytes(reference, 3) == _draw_bytes(batched, 3)
    status = er.read_status(reference, verify=True)
    assert status["run_complete_verified"] and status["verified_valid_draws"] == [0, 1, 2]
    # Tamper with one checkpoint: status rejects it, resume quarantines and recomputes it identically.
    vector_file = runner.RunPaths(batched).draw_directory(1) / runner.VECTOR_FILE
    vector_file.write_bytes(vector_file.read_bytes()[:-10])
    assert "draw_000001" in er.read_status(batched, verify=True)["verified_rejected_draws"]
    assert er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), batched, target_draws=3)["state"] == "completed"
    assert any(path.name.startswith("draw_000001") for path in (batched / "quarantine").iterdir())
    assert _draw_bytes(reference, 3) == _draw_bytes(batched, 3)
    # A changed seed or source is refused rather than combined.
    with pytest.raises(runner.IncompatibleRunError):
        er.run(er.ExpandedRotationEngine(replace(window, master_seed=1), sources), config(window, sources), reference, target_draws=3)


def test_resource_review_preflight_and_hard_stop_are_resumable(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 14)
    window = spec(14, ("whole_day", "within_week"))
    run_dir = tmp_path / "run"
    review = er.run(er.ExpandedRotationEngine(window, sources), config(window, sources, rss_review_bytes=1), run_dir, target_draws=2)
    assert review["state"] == "stopped_rss_review"
    calls = {"n": 0}

    def failing_preflight():
        calls["n"] += 1
        return {"memory_pressure_level": 4}, ["system memory pressure is critical"]

    stopped = er.run(er.ExpandedRotationEngine(window, sources), config(window, sources, preflight=failing_preflight), run_dir, target_draws=2)
    assert stopped["state"] == "stopped_preflight" and calls["n"] == 1
    hard = er.run(er.ExpandedRotationEngine(window, sources), config(window, sources, rss_hard_stop_bytes=1), run_dir, target_draws=2)
    assert hard["state"] == "stopped_resource_hard_limit"
    done = er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), run_dir, target_draws=2)
    assert done["state"] == "completed"
    events = [json.loads(line)["event"] for line in (run_dir / "events.jsonl").read_text().splitlines()]
    assert {"stopped_rss_review", "stopped_preflight", "stopped_resource_hard_limit", "run_completed"} <= set(events)


class _SlowEngine(er.ExpandedRotationEngine):
    def compute_draw(self, connection, identity, draw_index):
        connection.execute("SELECT count(*) FROM range(100000000000)").fetchall()  # interrupted long query
        return super().compute_draw(connection, identity, draw_index)


def test_critical_pressure_interrupts_a_running_query_and_leaves_no_false_completion(tmp_path: Path) -> None:
    sources = write_sources(tmp_path, 14)
    window = spec(14, ("whole_day",))
    run_dir = tmp_path / "run"
    started = time.monotonic()
    result = er.run(_SlowEngine(window, sources), config(window, sources, pressure_reader=lambda: 4), run_dir, target_draws=1)
    assert result["state"] == "stopped_resource_hard_limit" and "pressure" in result["reason"]
    assert time.monotonic() - started < 60
    assert er.read_status(run_dir, verify=True)["marker_directories"] == []
    assert er.run(er.ExpandedRotationEngine(window, sources), config(window, sources), run_dir, target_draws=1)["state"] == "completed"


# ---------------------------------------------------------------------------
# Convergence criterion
# ---------------------------------------------------------------------------


def test_convergence_criterion_rules_and_recommendations() -> None:
    rng = random.Random(3)
    tight = [1000.0 + rng.gauss(0, 1) for _ in range(100)]
    result = conv.evaluate(tight, 1000.0)
    assert result.status == "met" and set(result.checkpoints) == {25, 50, 75, 100}
    assert result.checkpoints[100]["mcse"] == pytest.approx(conv.mcse(tight))
    noisy = [1000.0 + rng.gauss(0, 50) for _ in range(100)]
    loose = conv.evaluate(noisy, 1000.0)
    assert not loose.precision_met and loose.status == "not_met"
    recommended = conv.required_draws(loose)
    assert recommended % 25 == 0 and recommended >= math.ceil(100 * (loose.precision_mcse / 2.0) ** 2)
    drifting = [1000.0] * 75 + [1500.0] * 25  # MCSE small relative to 0.2%? no: stability fails
    drift = conv.evaluate(drifting, 1000.0)
    assert not drift.stability_met and conv.required_draws(drift) >= 200
    assert conv.evaluate([0.0] * 100, 0.0).status == "degenerate_zero"
    undefined = conv.evaluate([0.0] * 99 + [1.0], 0.0)
    assert undefined.status == "undefined_scale" and not undefined.met
    with pytest.raises(ValueError):
        conv.evaluate([1.0] * 99, 1.0)


def test_window_evaluation_uses_fixed_real_scales_for_contrasts() -> None:
    rng = random.Random(4)
    metrics = conv.monitored_metrics(True)

    def rows(level: float) -> list[dict]:
        return [{metric: level + rng.gauss(0, 0.1) for metric in metrics} for _ in range(100)]

    draws = {"whole_day": rows(100.0), "dominant_fixed_whole_day": rows(100.0), "whole_day_cap163840": rows(101.0)}
    real = {"full": {metric: 120.0 for metric in metrics}}
    report = conv.evaluate_window(draws, real, {"whole_day", "dominant_fixed_whole_day"},
                                  sensitivity_real={metric: 121.0 for metric in metrics})
    assert report["all_met"]
    contrast = report["contrasts"]["dominant_fixed_whole_day-whole_day:input_tokens_p99"]
    assert contrast["scale"] == 120.0  # the real outcome, not the near-zero contrast
    assert "whole_day_cap163840-whole_day:offered_request_count_p99" not in report["contrasts"]
    assert report["outcomes"]["whole_day_cap163840:input_tokens_p99"]["scale"] == 121.0


# ---------------------------------------------------------------------------
# Launcher configuration (no data access)
# ---------------------------------------------------------------------------


def _launcher():
    spec_ = importlib.util.spec_from_file_location("b3_launcher", REPOSITORY / "scripts" / "run_step_5_b3_randomization.py")
    module = importlib.util.module_from_spec(spec_)
    spec_.loader.exec_module(module)
    return module


def test_launcher_fixes_the_approved_windows_seeds_and_experiments() -> None:
    launcher = _launcher()
    seeds = {name: window.master_seed for name, (window, _) in launcher.WINDOWS.items()}
    assert seeds == {"w1": 5201, "w2": 5202, "w3": 5203, "full_42d": 5242}
    w1, w2, w3, full = (launcher.WINDOWS[name][0] for name in ("w1", "w2", "w3", "full_42d"))
    assert (w1.start, w1.end, w2.start, w2.end, w3.start, w3.end) == (
        datetime(1970, 3, 21), datetime(1970, 4, 4), datetime(1970, 4, 4), datetime(1970, 4, 18),
        datetime(1970, 4, 18), datetime(1970, 5, 2))
    assert (full.start, full.end) == (datetime(1970, 3, 21), datetime(1970, 5, 2))
    for window in (w1, w2, w3):
        assert window.experiments[:4] == ("whole_day", "top10_fixed", "random_minute", "within_week")
        assert "whole_day_cap163840" in window.experiments and window.dominant_account is None
    assert "regime_whole_day" in w1.experiments and w2.regime is None and w3.regime is None
    assert set(full.experiments) == set(ALL_42) and full.dominant_account == "u2_0081968"
    assert (full.regime.transition_start, full.regime.transition_end) == (datetime(1970, 3, 31), datetime(1970, 4, 1))
    layout = er.window_layout(full)
    assert (layout.pre_minutes, layout.transition_minutes, layout.post_minutes) == (14_400, 1_440, 44_640)
    assert er.window_layout(w1).post_minutes == 3 * 1_440
    with pytest.raises(SystemExit):
        launcher.main(["run", "--window", "w2", "--run-dir", str(launcher.RUNS_ROOT / "x"), "--target-draws", "1"])
    with pytest.raises(SystemExit):
        launcher.main(["status", "--run-dir", "/tmp/elsewhere"])
    pilot = launcher.pilot_spec(full)
    assert pilot.master_seed == 1_005_242 and pilot.experiments == full.experiments and pilot.name != full.name
    with pytest.raises(SystemExit):  # a pilot run may not use the research root, nor a research run the pilot root
        launcher.main(["run", "--window", "w2", "--pilot", "--confirm-approved-empirical-run",
                       "--run-dir", str(launcher.RUNS_ROOT / "x"), "--target-draws", "1"])
