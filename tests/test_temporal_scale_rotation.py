"""Synthetic tests for the Step 9 within-hour / within-day circular rotations (src/temporal_scale_rotation.py)
and the independent validator (src/temporal_scale_validation.py).  No empirical data are read except in the
launcher test, which only reads saved run identities (metadata)."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import importlib.util
import itertools
import json
from pathlib import Path
import random
import sys

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import checkpointed_rotation as runner
from src import dataset_catalog as catalog
from src import expanded_rotation as er
from src import temporal_scale_rotation as ts
from src import temporal_scale_validation as tv

REPOSITORY = Path(__file__).resolve().parents[1]
START = datetime(1970, 3, 21)
DAYS = 14
N = DAYS * 1440
COLUMNS = ("request_count", "it_tokens_sum", "ot_tokens_sum", "offered_request_count", "missing_token_request_count")
ATTR = dict(ts.MEASURE_ATTRIBUTES)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _write(path: Path, columns: dict, types: dict) -> Path:
    pq.write_table(pa.table({k: pa.array(v, type=types[k]) for k, v in columns.items()}), path)
    return path


def write_sources(directory: Path, *, accounts: int = 25, rows: int = 120, seed: int = 11) -> er.SourceFiles:
    """Sparse real-scale (1440-minute days) block files; nested populations; offered = requests + missing."""
    rng = random.Random(seed)
    primary: dict[tuple[str, int], list] = {}
    for a in range(accounts):
        # bursty accounts: rows clustered near hour and day boundaries plus scattered rows and out-of-window rows
        anchors = [rng.randrange(N) for _ in range(4)] + [60 * rng.randrange(N // 60) - 1, 1440 * rng.randrange(1, DAYS)]
        minutes = {m for m in (anchor + rng.randint(-3, 3) for anchor in anchors for _ in range(rows // 6))}
        minutes |= {rng.randrange(-30, N + 30) for _ in range(rows // 3)}
        for m in minutes:
            primary[(f"a{a:03d}", m)] = [rng.randint(1, 6), float(rng.randint(0, 400_000)), float(rng.randint(0, 3_000))]
    sensitivity = {k: list(v) for k, v in primary.items()}
    for m in rng.sample(range(N), 4):
        sensitivity[("s000", m)] = [1, 170_000.0, 9.0]
    offered = {}
    for key, value in sensitivity.items():
        miss = rng.randint(0, 2)
        offered[key] = [value[0] + miss, miss]
    for m in rng.sample(range(N), 5):
        offered[("z000", m)] = [2, 2]
    files: dict[str, list[Path]] = {"primary": [], "sensitivity": [], "offered": []}
    tok = {"user_id": pa.string(), "minute_start": pa.timestamp("us"), "request_count": pa.int64(),
           "it_tokens_sum": pa.float64(), "ot_tokens_sum": pa.float64()}
    off = {"user_id": pa.string(), "minute_start": pa.timestamp("us"), "offered_request_count": pa.int64(),
           "jointly_missing_it_ot_requests": pa.int64()}
    for block in range(2):
        def part(rows_):
            return sorted(k for k in rows_ if (k[1] >= N // 2) == bool(block))
        for kind, data in (("primary", primary), ("sensitivity", sensitivity)):
            keys = part(data)
            files[kind].append(_write(directory / f"{kind}_{block}.parquet", {
                "user_id": [k[0] for k in keys], "minute_start": [START + timedelta(minutes=k[1]) for k in keys],
                "request_count": [data[k][0] for k in keys], "it_tokens_sum": [data[k][1] for k in keys],
                "ot_tokens_sum": [data[k][2] for k in keys]}, tok))
        keys = part(offered)
        files["offered"].append(_write(directory / f"offered_{block}.parquet", {
            "user_id": [k[0] for k in keys], "minute_start": [START + timedelta(minutes=k[1]) for k in keys],
            "offered_request_count": [offered[k][0] for k in keys], "jointly_missing_it_ot_requests": [offered[k][1] for k in keys]}, off))
    expected = {str(p.resolve()): runner.sha256_file(p) for kind in files.values() for p in kind}
    return er.SourceFiles(tuple(files["primary"]), tuple(files["sensitivity"]), tuple(files["offered"]), expected)


def spec(experiments=ts.DEFAULT_EXPERIMENTS, *, seed: int = 9101, regime_days: int | None = None) -> er.WindowSpec:
    regime = None
    if regime_days is not None:
        first = START + timedelta(days=regime_days)
        regime = er.RegimePartition(first, first + timedelta(days=1), "synthetic")
    return er.WindowSpec("synthetic", START, START + timedelta(days=DAYS), seed, tuple(experiments), regime=regime)


def connection() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET threads = 1")
    return con


def config(window: er.WindowSpec, sources: er.SourceFiles, **overrides) -> runner.RunnerConfig:
    base = runner.RunnerConfig(
        derivative_path=sources.primary[0], window_start=window.start, window_end=window.end, master_seed=window.master_seed,
        day_minutes=window.day_minutes, sample_interval_seconds=0.05, heartbeat_interval_seconds=0.1, crash_diagnostics=False,
        install_signal_handlers=False)
    return replace(base, **overrides)


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    """Sources, a saved expanded-engine run (random_minute) to be coupled to, and its window."""
    directory = tmp_path_factory.mktemp("step9")
    sources = write_sources(directory)
    saved_spec = er.WindowSpec("synthetic", START, START + timedelta(days=DAYS), 9101, ("whole_day", "random_minute"))
    saved_dir = directory / "saved"
    assert er.run(er.ExpandedRotationEngine(saved_spec, sources), config(saved_spec, sources), saved_dir, target_draws=3)["state"] == "completed"
    return {"dir": directory, "sources": sources, "saved": ts.SavedRun(saved_dir, "full")}


def engine_ready(world, window=None):
    engine = ts.TemporalScaleEngine(window or spec(), world["sources"], world["saved"])
    con = connection()
    identity = engine.build_identity(con)
    return engine, con, identity


def dense(vectors: er.MeasureVectors) -> dict[str, np.ndarray]:
    return {c: np.asarray(getattr(vectors, ATTR[c]), dtype=np.float64) for c in COLUMNS}


def records_full(engine, con, draw):
    return {e: dense(v) for e, p, v, _ in engine.compute_records(con, draw) if p == "full"}


def account_rows(con, sources, files_kind="primary"):
    files = getattr(sources, files_kind)
    return con.execute(f"""SELECT user_id, date_diff('minute', {er._ts(START)}, minute_start) AS m, *
                           FROM read_parquet({er._files(files)})
                           WHERE minute_start >= {er._ts(START)} AND minute_start < {er._ts(START + timedelta(days=DAYS))}""").df()


# ---------------------------------------------------------------------------
# Mapping
# ---------------------------------------------------------------------------


def test_hand_checkable_mapping_and_half_open_boundaries() -> None:
    layout = ts.window_layout(spec())
    m = np.array([0, 59, 60, 119, 1439, 1440, 2879, N - 1])
    o = np.full(len(m), 61)  # within-day 61, within-hour 1
    assert ts.map_minutes("within_hour", m, o, None, layout).tolist() == [1, 0, 61, 60, 1380, 1441, 2820, N - 60]
    assert ts.map_minutes("within_day", m, o, None, layout).tolist() == [61, 120, 121, 180, 60, 1501, 1500, N - 1440 + 60]
    assert ts.map_minutes("within_hour", m, np.zeros(len(m), int), None, layout).tolist() == m.tolist()
    assert ts.map_minutes("within_day", m, np.full(len(m), 1440 * 3), None, layout).tolist() == m.tolist()  # offsets act mod 1440


@pytest.mark.parametrize("transform", ["within_hour", "within_day", "random_minute"])
def test_sql_mapping_equals_numpy_reference_and_is_a_bijection(transform: str) -> None:
    layout = ts.window_layout(spec())
    rng = np.random.default_rng(3)
    minutes = np.arange(N)
    o, w = rng.integers(0, 1440), rng.integers(0, DAYS) * 1440
    con = connection()
    con.register("t", pa.table({"minute_index": minutes, "off_within_day": np.full(N, o), "off_within_hour": np.full(N, o % 60),
                                "off_whole_day": np.full(N, w)}))
    got = con.execute(f"SELECT {ts.mapped_index_sql(transform, layout)} FROM t ORDER BY minute_index").fetchnumpy()
    got = next(iter(got.values()))
    ref = ts.map_minutes(transform, minutes, np.full(N, o), np.full(N, w), layout)
    assert np.array_equal(got, ref)
    assert sorted(ref.tolist()) == minutes.tolist()  # bijection on the window
    if transform != "random_minute":
        width = 60 if transform == "within_hour" else 1440
        assert np.array_equal(ref // width, minutes // width)  # never leaves its half-open block


def test_layout_rejects_unsupported_windows() -> None:
    with pytest.raises(ValueError):
        ts.window_layout(replace(spec(), end=START + timedelta(days=10)))
    with pytest.raises(ValueError):
        ts.window_layout(replace(spec(), start=START + timedelta(hours=1), end=START + timedelta(days=14, hours=1)))
    with pytest.raises(ValueError):
        ts.window_layout(replace(spec(), dominant_account="a000"))
    with pytest.raises(ValueError):
        ts.window_layout(spec(("whole_day",)))
    assert ts.expected_groups(spec(), ts.window_layout(spec()))[-1] == ("random_minute_replica", "full")


# ---------------------------------------------------------------------------
# Offsets
# ---------------------------------------------------------------------------


def test_offsets_are_coupled_deterministic_uniform_and_equal_saved_streams() -> None:
    window = spec()
    layout = ts.window_layout(window)
    order = [f"a{i:05d}" for i in range(3000)]
    first = ts.make_offsets(order, master_seed=5201, draw_index=4, spec=window, layout=layout)
    assert first == ts.make_offsets(order, master_seed=5201, draw_index=4, spec=window, layout=layout)
    assert first["within_day"] != ts.make_offsets(order, master_seed=5201, draw_index=5, spec=window, layout=layout)["within_day"]
    assert first["within_hour"] == [v % 60 for v in first["within_day"]]
    assert min(first["within_day"]) >= 0 and max(first["within_day"]) < 1440
    # equal to the round-1 and expanded-engine streams for the same order, seed and draw
    r1 = catalog.make_account_rotation_offsets(order, master_seed=5201, draw_index=4, day_minutes=1440, days=14)
    assert first["within_day"] == [x.within_day_offset_minutes for x in r1]
    assert first["whole_day"] == [x.whole_day_offset_minutes for x in r1]
    expanded = er.make_offsets(order, master_seed=5201, draw_index=4, spec=er.WindowSpec("x", START, window.end, 5201, ("random_minute",)),
                               layout=er.window_layout(er.WindowSpec("x", START, window.end, 5201, ("random_minute",))))
    assert first["within_day"] == expanded["within_day"] and first["whole_day"] == expanded["whole_day"]
    # pooled marginals: within-hour exactly uniform in law (1440 = 24*60); empirical check with a loose chi-square bound
    pooled_o, pooled_b = np.zeros(1440), np.zeros(60)
    for draw in range(40):
        o = np.array(ts.make_offsets(order, master_seed=5201, draw_index=draw, spec=window, layout=layout)["within_day"])
        pooled_o += np.bincount(o, minlength=1440)
        pooled_b += np.bincount(o % 60, minlength=60)
    for counts, df in ((pooled_o, 1439), (pooled_b, 59)):
        e = counts.sum() / len(counts)
        chi2 = ((counts - e) ** 2 / e).sum()
        assert abs(chi2 - df) < 6 * np.sqrt(2 * df)
    with pytest.raises(ValueError):
        ts.make_offsets(["a", "a"], master_seed=1, draw_index=0, spec=window, layout=layout)


def test_independent_validator_offsets_equal_engine_offsets() -> None:
    window = spec()
    order = [f"u{i}" for i in range(500)]
    engine = ts.make_offsets(order, master_seed=77, draw_index=9, spec=window, layout=ts.window_layout(window))
    mine = tv.offsets(order, 77, 9, DAYS)
    for key in ("within_day", "within_hour", "whole_day"):
        assert np.array_equal(np.asarray(engine[key]), mine[key])
    assert tv.seed(77, 9, "within_day") == catalog._derived_seed(77, 9, "within_day")


# ---------------------------------------------------------------------------
# Engine: conservation, joint movement, zero minutes, lag structure, replica
# ---------------------------------------------------------------------------


def test_identity_order_saved_reference_and_real_vector(world) -> None:
    engine, con, identity = engine_ready(world)
    saved_identity = json.loads((world["saved"].path / "run_identity.json").read_text())
    assert identity["account_ordering"]["sha256"] == saved_identity["account_ordering"]["sha256"]
    assert identity["saved_run_reference"]["account_order_check"]["match"]
    assert identity["seed_configuration"]["streams"] == ["whole_day", "within_day"]
    roles = {e["name"]: e["role"] for e in identity["methodology"]["experiments"]}
    assert roles == {"within_hour_circular": "research", "within_day_circular": "research", "random_minute_replica": "validation_replica"}
    real = dense(engine.real["primary"])
    saved_real = pq.read_table(world["saved"].path / er.REAL_VECTOR_FILE).to_pandas()
    saved_real = saved_real[(saved_real.experiment == "real") & (saved_real.period == "full")].sort_values("minute_start")
    for c in COLUMNS:
        assert np.array_equal(real[c], saved_real[c].to_numpy(np.float64))
    assert (real["request_count"] == 0).sum() > N / 2  # sparse: many zero minutes stay on the grid
    assert identity["invariant_reference"]["hourly"]["it_tokens_sum"] == ts.block_totals(real["it_tokens_sum"], 60)


def test_saved_reference_rejects_seed_window_and_order_mismatch(world, tmp_path) -> None:
    with pytest.raises(runner.IncompatibleRunError):
        engine_ready(world, replace(spec(), master_seed=1))
    # primary-tier scope (round-1 style): saved order digest equals the new primary-tier digest only
    saved = world["saved"].path
    fake = tmp_path / "r1like"
    fake.mkdir()
    identity = json.loads((saved / "run_identity.json").read_text())
    tier = identity["account_ordering"]["tier_sha256"]["primary"]
    identity["account_ordering"] = {"sha256": tier, "count": identity["account_ordering"]["tier_counts"]["primary"]}
    (fake / "run_identity.json").write_text(json.dumps(identity))
    (fake / "RUN_COMPLETE.json").write_text("{}")
    engine = ts.TemporalScaleEngine(spec(), world["sources"], ts.SavedRun(fake, "primary_tier"))
    con = connection()
    assert engine.build_identity(con)["saved_run_reference"]["account_order_check"]["scope"].startswith("primary tier")
    with pytest.raises(runner.IncompatibleRunError):  # the same digest is not the full tiered order
        ts.TemporalScaleEngine(spec(), world["sources"], ts.SavedRun(fake, "full")).build_identity(connection())


@pytest.mark.parametrize("draw", [0, 1, 2])
def test_conservation_hourly_daily_total_and_replica(world, draw: int) -> None:
    engine, con, identity = engine_ready(world)
    real = dense(engine.real["primary"])
    full = records_full(engine, con, draw)
    for c in COLUMNS:
        h, d = full["within_hour_circular"][c], full["within_day_circular"][c]
        assert np.array_equal(h.reshape(-1, 60).sum(1), real[c].reshape(-1, 60).sum(1))  # aggregate hourly identical
        assert np.array_equal(h.reshape(-1, 1440).sum(1), real[c].reshape(-1, 1440).sum(1))
        assert np.array_equal(d.reshape(-1, 1440).sum(1), real[c].reshape(-1, 1440).sum(1))
        assert h.sum() == d.sum() == real[c].sum()
        assert (h >= 0).all() and (d >= 0).all()
    assert not np.array_equal(full["within_day_circular"]["it_tokens_sum"].reshape(-1, 60).sum(1), real["it_tokens_sum"].reshape(-1, 60).sum(1))
    saved = pq.read_table(runner.RunPaths(world["saved"].path).draw_directory(draw) / runner.VECTOR_FILE).to_pandas()
    saved = saved[(saved.experiment == "random_minute") & (saved.period == "full")].sort_values("minute_start")
    for c in COLUMNS:
        assert np.array_equal(full["random_minute_replica"][c], saved[c].to_numpy(np.float64))


def test_per_account_joint_movement_and_conservation(world) -> None:
    """Each account-minute row (all five measures) moves to one target; per-account hourly/daily totals are kept."""
    engine, con, identity = engine_ready(world)
    offsets = ts.make_offsets(engine.account_order, master_seed=engine.spec.master_seed, draw_index=1, spec=engine.spec, layout=engine.layout)
    position = {a: i for i, a in enumerate(engine.account_order)}
    for kind, cols in (("primary", ("request_count", "it_tokens_sum", "ot_tokens_sum")),
                       ("offered", ("offered_request_count", "jointly_missing_it_ot_requests"))):
        rows = account_rows(con, world["sources"], kind)
        o = np.array([offsets["within_day"][position[a]] for a in rows.user_id])
        for transform, width in (("within_hour", 60), ("within_day", 1440)):
            target = ts.map_minutes(transform, rows.m.to_numpy(), o, None, engine.layout)
            moved = rows.assign(t=target)
            assert (moved.t // width == moved.m // width).all()
            for col in cols:
                before = moved.groupby(["user_id", moved.m // width])[col].sum()
                after = moved.groupby(["user_id", moved.t // width])[col].sum()
                assert before.to_dict() == after.to_dict()
            # rows of one account never collide: the joint row is moved intact (no merging with another minute)
            assert not moved.duplicated(["user_id", "t"]).any()
    # aggregate vectors equal the sum of the moved joint rows
    full = records_full(engine, con, 1)
    rows = account_rows(con, world["sources"], "primary")
    o = np.array([offsets["within_day"][position[a]] for a in rows.user_id])
    t = ts.map_minutes("within_hour", rows.m.to_numpy(), o, None, engine.layout)
    ref = np.zeros(N)
    np.add.at(ref, t, rows.it_tokens_sum.to_numpy())
    assert np.array_equal(ref, full["within_hour_circular"]["it_tokens_sum"])


def test_lag_relationships_single_account() -> None:
    """For one account, within-hour rotation keeps every lag-60 pair (x(m), x(m+60)) and lag-1 pairs except at the
    hour wrap; within-day keeps lag-1440 pairs and lag-1 pairs except at the day wrap."""
    layout = ts.window_layout(spec())
    rng = np.random.default_rng(5)
    x = rng.integers(0, 5, N).astype(float)

    def rotate(transform, o):
        y = np.zeros(N)
        y[ts.map_minutes(transform, np.arange(N), np.full(N, o), None, layout)] = x
        return y

    def lag(v, k):
        return float((v[:-k] * v[k:]).sum())

    for o in (0, 7, 59, 61, 1439):
        h, d = rotate("within_hour", o), rotate("within_day", o)
        assert lag(h, 60) == lag(x, 60)
        assert lag(d, 1440) == lag(x, 1440)
        b = o % 60
        if b:
            # adjacency kept for minute pairs that do not straddle the circular boundary
            u = np.arange(N - 1)
            kept = u[(u % 60 != 59) & ((u % 60 + b) % 60 != 59)]  # pair in one hour and not at the rotated wrap
            target = ts.map_minutes("within_hour", kept, np.full(len(kept), o), None, layout)
            assert np.array_equal(target + 1, ts.map_minutes("within_hour", kept + 1, np.full(len(kept), o), None, layout))
            broken = u[(u % 60 + b) % 60 == 59]  # the pair straddling the rotated circular boundary is split
            assert not np.array_equal(ts.map_minutes("within_hour", broken, np.full(len(broken), o), None, layout) + 1,
                                      ts.map_minutes("within_hour", broken + 1, np.full(len(broken), o), None, layout))


def test_zero_and_sparse_rows_stay_on_the_full_grid(world) -> None:
    engine, con, identity = engine_ready(world)
    for e, p, v, metrics in engine.compute_records(con, 0):
        assert metrics["minutes"] == {"full": N, "first_half": N // 2, "second_half": N // 2}[p]
        assert len(v.request_count) == metrics["minutes"]


def test_regime_window_keeps_transition_day_statistics(world) -> None:
    window = spec(regime_days=6)
    engine, con, identity = engine_ready(world, window)
    assert "transition_day" in identity["methodology"]["real_periods"]
    stats = {(e, p): m for e, p, _, m in engine.compute_records(con, 0)}
    assert stats[("within_day_circular", "full")]["transition_day_input_tokens_max"] is not None


# ---------------------------------------------------------------------------
# Expected variance identities and p99
# ---------------------------------------------------------------------------


def test_expected_variance_identity_by_exhaustive_enumeration() -> None:
    rng = np.random.default_rng(1)
    width, blocks, accounts = 3, 4, 3
    x = rng.integers(0, 7, (accounts, width * blocks)).astype(float)
    n = width * blocks
    observed = []
    for phases in itertools.product(range(width), repeat=accounts):
        s = np.zeros(n)
        for a, b in enumerate(phases):
            m = np.arange(n)
            s[m - m % width + (m % width + b) % width] += x[a]
        observed.append(ts.pvar(s))
    within = sum(ts.within_block_variance(x[a], width) for a in range(accounts))
    expected = ts.expected_variance(x.sum(0), within, width)["expected_variance"]
    assert np.isclose(np.mean(observed), expected, rtol=0, atol=1e-12)
    # fully random minute: E = sum_a Var_a (a special case: one block of width n)
    observed = []
    for phases in itertools.product(range(n), repeat=2):
        s = np.zeros(n)
        for a, b in enumerate(phases):
            s[(np.arange(n) + b) % n] += x[a]
        observed.append(ts.pvar(s))
    assert np.isclose(np.mean(observed), ts.pvar(x[0]) + ts.pvar(x[1]), atol=1e-12)


def test_sparse_account_within_equals_dense(world) -> None:
    con = connection()
    rows = account_rows(con, world["sources"], "primary")
    for width in (60, 1440):
        dense_sum = 0.0
        for _, g in rows.groupby("user_id"):
            v = np.zeros(N)
            np.add.at(v, g.m.to_numpy(), g.it_tokens_sum.to_numpy())
            dense_sum += ts.within_block_variance(v, width)
        got = ts.sparse_account_within(con, world["sources"].primary, spec(), "it_tokens_sum", width, N)
        assert np.isclose(got, dense_sum, rtol=1e-12)


def test_exact_p99_order_statistic() -> None:
    values = np.random.default_rng(2).permutation(N).astype(float)
    assert tv.p99(values) == catalog.empirical_p99(values.tolist()) == float(np.sort(values)[19958])  # x_(19959), 1-indexed
    assert -(-99 * N // 100) == 19959


# ---------------------------------------------------------------------------
# Checkpoint validation, runs, resumption and independent validation
# ---------------------------------------------------------------------------


def test_validate_tables_rejects_cross_hour_moves_that_keep_statistics(world) -> None:
    engine, con, identity = engine_ready(world)
    vectors, statistics = engine.compute_draw(con, identity, 0)
    assert ts.validate_tables(vectors, statistics, draw_index=0, identity=identity)["temporal_invariants"]["exact"]
    frame = vectors.to_pandas()
    rows = frame.index[(frame.experiment == "within_hour_circular") & (frame.period == "full")]
    values = frame.loc[rows, "it_tokens_sum"].to_numpy()
    i = int(np.flatnonzero(values)[0])
    j = (i + 60) % N if values[(i + 60) % N] != values[i] else (i + 120) % N
    for part in ("full", "first_half" if (i < N // 2) == (j < N // 2) else None):
        if part is None:
            continue
        idx = frame.index[(frame.experiment == "within_hour_circular") & (frame.period == part)]
        offset = 0 if part == "full" or i < N // 2 else N // 2
        a, b = idx[i - offset], idx[j - offset]
        frame.loc[[a, b], "it_tokens_sum"] = frame.loc[[b, a], "it_tokens_sum"].to_numpy()
    if not ((i < N // 2) == (j < N // 2)):
        pytest.skip("synthetic swap crosses the week boundary")
    tampered = pa.Table.from_pandas(frame, schema=er.VECTOR_SCHEMA, preserve_index=False)
    with pytest.raises(Exception, match="hourly"):
        ts.validate_tables(tampered, statistics, draw_index=0, identity=identity)


def _bytes(directory: Path, draws: int):
    paths = runner.RunPaths(directory)
    return [(runner.sha256_file(paths.draw_directory(i) / runner.VECTOR_FILE), runner.sha256_file(paths.draw_directory(i) / runner.STATISTICS_FILE))
            for i in range(draws)]


@dataclass(frozen=True)
class _Window:
    name: str
    spec: er.WindowSpec
    saved: ts.SavedRun


def test_durable_checkpoints_resumption_and_independent_validation(world, tmp_path) -> None:
    window = spec()
    sources = world["sources"]
    reference = tmp_path / "reference"
    assert ts.run(ts.TemporalScaleEngine(window, sources, world["saved"]), config(window, sources), reference, target_draws=3)["state"] == "completed"
    batched = tmp_path / "batched"
    assert ts.run(ts.TemporalScaleEngine(window, sources, world["saved"]), config(window, sources), batched, target_draws=3,
                  max_new_draws=1)["state"] == "stopped_resumable"
    assert ts.run(ts.TemporalScaleEngine(window, sources, world["saved"]), config(window, sources), batched, target_draws=3,
                  draw_order=[2, 1, 0])["state"] == "completed"
    assert _bytes(reference, 3) == _bytes(batched, 3)
    status = ts.read_status(reference, verify=True)
    assert status["run_complete_verified"] and status["verified_valid_draws"] == [0, 1, 2]
    with pytest.raises(runner.IncompatibleRunError):
        ts.run(ts.TemporalScaleEngine(replace(window, master_seed=3), sources, world["saved"]), config(window, sources), reference,
               target_draws=3)

    w = _Window("synthetic", window, world["saved"])
    saved_vectors = lambda d: runner.RunPaths(world["saved"].path).draw_directory(d) / runner.VECTOR_FILE  # noqa: E731
    report = tv.validate_run(reference, w, sources, con=connection(), saved_vector_path=saved_vectors,
                             saved_real_path=world["saved"].path / er.REAL_VECTOR_FILE, saved_fields=COLUMNS, draws=3, rotate_draws=(0, 2))
    assert report["ok"], report["failed"]
    assert report["n_checks"] >= 20

    # a saved run whose random-minute vectors differ (different seed) makes the replica check fail
    other_spec = replace(window, master_seed=4242)
    other_saved = tmp_path / "other_saved"
    er.run(er.ExpandedRotationEngine(er.WindowSpec("synthetic", START, window.end, 4242, ("random_minute",)), sources),
           config(other_spec, sources), other_saved, target_draws=3)
    bad = tv.validate_run(reference, w, sources, con=connection(),
                          saved_vector_path=lambda d: runner.RunPaths(other_saved).draw_directory(d) / runner.VECTOR_FILE,
                          saved_real_path=world["saved"].path / er.REAL_VECTOR_FILE, saved_fields=COLUMNS, draws=3, rotate_draws=(0,))
    assert "all_draws:replica_equals_saved_random_minute" in bad["failed"]


# ---------------------------------------------------------------------------
# Launcher configuration (reads saved run identities only)
# ---------------------------------------------------------------------------


def _launcher():
    module_spec = importlib.util.spec_from_file_location("step9_launcher", REPOSITORY / "scripts" / "run_step_9_temporal_scale.py")
    module = importlib.util.module_from_spec(module_spec)
    sys.modules["step9_launcher"] = module
    module_spec.loader.exec_module(module)
    return module


def test_launcher_windows_seeds_and_draws() -> None:
    launcher = _launcher()
    assert launcher.WINDOW_ORDER == ("r1", "r2_w1", "r2_w2", "r2_w3", "r3", "r4")
    assert launcher.DRAWS == 100 and tuple(launcher.REPRODUCE) == (0, 99)
    for name, window in launcher.WINDOWS.items():
        assert window.spec.experiments == ts.DEFAULT_EXPERIMENTS
        assert (window.spec.end - window.spec.start) == timedelta(days=14)
        assert window.spec.master_seed == launcher.EXPECTED_SEEDS[name]
        identity_path = window.saved.path / "run_identity.json"
        if identity_path.exists():
            saved = json.loads(identity_path.read_text())
            assert saved["seed_configuration"]["master_seed"] == window.spec.master_seed
            assert saved["window"]["start_inclusive"] == window.spec.start.isoformat()
    assert launcher.WINDOWS["r1"].saved.order_scope == "primary_tier"
    assert launcher.WINDOWS["r2_w1"].spec.regime is not None
