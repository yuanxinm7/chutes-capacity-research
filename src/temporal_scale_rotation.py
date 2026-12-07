"""Step 9 temporal-scale rotations: within-hour and within-day circular phase shifts.

A separate engine module so that ``src/expanded_rotation.py`` (and therefore the
implementation fingerprints recorded by every completed round-2 and Gate D run)
is unchanged.  It reuses that module's data access, metric, table and
conservation code and adds:

* ``within_hour_circular``: minute m = 60H + u -> 60H + ((u + b_a) mod 60);
* ``within_day_circular``:  minute m = 1440d + t -> 1440d + ((t + o_a) mod 1440);
* ``random_minute_replica``: the existing random-minute mapping, unchanged
  (``er.mapped_index_sql('random_minute', ...)``), run only to verify exact
  reproduction of the saved random-minute vectors; it is not a research
  experiment and is never counted as new Monte Carlo evidence.

Offsets (coupled to the saved runs): o_a is the existing named stream
``within_day`` (Uniform{0..1439}; Python ``random.Random`` seeded with
SHA-256(master_seed|draw_index|"within_day") via the round-1 ``_derived_seed``;
consumed once per account in the window's shared account order), b_a = o_a mod 60
(exactly Uniform{0..59} because 1440 = 24 * 60).  The replica additionally uses the
existing ``whole_day`` stream.  One offset per account per draw, reused in every
hour / day.

The whole account-minute row (request count, input and output tokens, offered and
jointly-missing-token request counts) moves with one index map, so joint values and
all totals are preserved exactly; per draw the validator checks that aggregate
hourly (within-hour) or daily (within-day) totals equal the real ones.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import inspect
import json
from pathlib import Path
import random
import sys
from typing import Any, Mapping, Sequence

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from src import checkpointed_rotation as runner
from src import dataset_catalog as catalog
from src import expanded_rotation as er

ENGINE_KIND = "step9_temporal_scale_rotation_run"
ENGINE_FORMAT_VERSION = 1
HOUR_MINUTES = 60
DAY_MINUTES = er.DAY_MINUTES
WEEK_DAYS = er.WEEK_DAYS
REAL_VECTOR_FILE = er.REAL_VECTOR_FILE
PRIMARY = er.PRIMARY

RESEARCH = "research"
REPLICA = "validation_replica"


@dataclass(frozen=True)
class Experiment:
    name: str
    transform: str
    role: str
    periods: tuple[str, ...]


EXPERIMENTS: dict[str, Experiment] = {
    e.name: e
    for e in (
        Experiment("within_hour_circular", "within_hour", RESEARCH, ("full", "first_half", "second_half")),
        Experiment("within_day_circular", "within_day", RESEARCH, ("full", "first_half", "second_half")),
        Experiment("random_minute_replica", "random_minute", REPLICA, ("full",)),
    )
}
DEFAULT_EXPERIMENTS = tuple(EXPERIMENTS)

OFFSET_DISTRIBUTIONS = {
    "within_day_circular": (
        "o_a = existing stream 'within_day' Uniform integer {0,...,1439}; each minute 1440d + t moves to 1440d + ((t + o_a) mod 1440); "
        "the same o_a in every day"
    ),
    "within_hour_circular": (
        "b_a = o_a mod 60 (Uniform integer {0,...,59}); each minute 60H + u moves to 60H + ((u + b_a) mod 60); the same b_a in every clock hour"
    ),
    "random_minute_replica": "the existing random-minute mapping (whole_day offset plus within_day offset, circular over the window); validation only",
}
RNG_DESCRIPTION = (
    "Python random.Random (Mersenne Twister); per-draw named streams seeded from SHA-256(master_seed|draw_index|stream_label) "
    "(round-1 _derived_seed); each stream consumed once per account in the window's shared account order; streams used: "
    "'within_day' (both research rotations) and 'whole_day' (replica only); within-hour offset derived as within_day mod 60"
)


# ---------------------------------------------------------------------------
# Layout, periods and offsets
# ---------------------------------------------------------------------------


def window_layout(spec: er.WindowSpec) -> er.Layout:
    """Layout of a whole-week window (14-day windows have two weeks); validates the experiment list."""
    day = spec.day_minutes
    if day != DAY_MINUTES:
        raise ValueError("Step 9 requires 1440-minute days")
    minutes = er._minutes_between(spec.start, spec.end)
    week = WEEK_DAYS * day
    if minutes <= 0 or minutes % week:
        raise ValueError("Step 9 windows must contain a whole number of seven-day weeks")
    if spec.start.hour or spec.start.minute or spec.start.second:
        raise ValueError("windows must start at a normalized midnight")
    if not spec.experiments or len(set(spec.experiments)) != len(spec.experiments):
        raise ValueError("experiments must be a non-empty list of unique names")
    unknown = set(spec.experiments) - set(EXPERIMENTS)
    if unknown:
        raise ValueError(f"unknown experiments: {sorted(unknown)}")
    if spec.dominant_account is not None:
        raise ValueError("Step 9 does not hold accounts fixed")
    pre = transition = post = None
    if spec.regime is not None:
        pre = er._minutes_between(spec.start, spec.regime.transition_start)
        transition = er._minutes_between(spec.regime.transition_start, spec.regime.transition_end)
        post = er._minutes_between(spec.regime.transition_end, spec.end)
        if transition != day or pre <= 0 or post <= 0 or pre % day or post % day:
            raise ValueError("regime partition must be whole days with a one-day transition")
    return er.Layout(minutes, minutes // day, week, minutes // week, pre, transition, post)


def period_labels(experiment: str, layout: er.Layout) -> tuple[str, ...]:
    labels = EXPERIMENTS[experiment].periods
    if layout.weeks != 2 and labels != ("full",):
        return ("full",) + tuple(f"week_{k + 1}" for k in range(layout.weeks))
    return labels


def expected_groups(spec: er.WindowSpec, layout: er.Layout) -> list[tuple[str, str]]:
    return [(name, period) for name in spec.experiments for period in period_labels(name, layout)]


def real_periods(layout: er.Layout) -> tuple[str, ...]:
    periods = ["full"] + (["first_half", "second_half"] if layout.weeks == 2 else [f"week_{k + 1}" for k in range(layout.weeks)])
    if layout.transition_range is not None:
        periods += ["pre_transition", "transition_day", "post_transition"]
    return tuple(periods)


def needed_streams(spec: er.WindowSpec) -> tuple[str, ...]:
    streams = ["within_day"]
    if any(EXPERIMENTS[name].transform == "random_minute" for name in spec.experiments):
        streams.insert(0, "whole_day")
    return tuple(streams)


def make_offsets(account_order: Sequence[str], *, master_seed: int, draw_index: int, spec: er.WindowSpec,
                 layout: er.Layout) -> dict[str, list[int]]:
    """Offsets (minutes) per stream, one per account in ``account_order``.

    The 'whole_day' and 'within_day' streams are generated exactly as in
    :func:`src.expanded_rotation.make_offsets` (and the round-1
    :func:`src.dataset_catalog.make_account_rotation_offsets`); 'within_hour' is
    derived as within_day mod 60 and consumes no random numbers.
    """
    if len(set(account_order)) != len(account_order) or any(not account for account in account_order):
        raise ValueError("account_order must contain unique non-empty account IDs")
    ranges = {"whole_day": (layout.days, DAY_MINUTES), "within_day": (DAY_MINUTES, 1)}
    offsets: dict[str, list[int]] = {}
    for stream in needed_streams(spec):
        count, unit = ranges[stream]
        rng = random.Random(catalog._derived_seed(master_seed, draw_index, stream))
        offsets[stream] = [rng.randrange(count) * unit for _ in account_order]
    offsets["within_hour"] = [value % HOUR_MINUTES for value in offsets["within_day"]]
    return offsets


def mapped_index_sql(transform: str, layout: er.Layout) -> str:
    """SQL mapping ``minute_index`` to its rotated index for one account row."""
    i = "minute_index"
    if transform == "real":
        return i
    if transform == "random_minute":
        return er.mapped_index_sql("random_minute", None, layout)  # unchanged existing mapping
    if transform == "within_hour":
        h = HOUR_MINUTES
        return f"((({i}) // {h}) * {h} + ((({i}) % {h}) + off_within_hour) % {h})"
    if transform == "within_day":
        d = DAY_MINUTES
        return f"((({i}) // {d}) * {d} + ((({i}) % {d}) + off_within_day) % {d})"
    raise ValueError(f"unknown transform {transform!r}")


def map_minutes(transform: str, minutes: np.ndarray, within_day: np.ndarray, whole_day: np.ndarray | None,
                layout: er.Layout) -> np.ndarray:
    """Dense numpy reference of :func:`mapped_index_sql` (per-row offsets already looked up)."""
    minutes = np.asarray(minutes, dtype=np.int64)
    if transform == "real":
        return minutes.copy()
    if transform == "random_minute":
        return (minutes + whole_day + within_day) % layout.minutes
    if transform == "within_hour":
        return minutes - minutes % HOUR_MINUTES + (minutes % HOUR_MINUTES + within_day % HOUR_MINUTES) % HOUR_MINUTES
    if transform == "within_day":
        return minutes - minutes % DAY_MINUTES + (minutes % DAY_MINUTES + within_day) % DAY_MINUTES
    raise ValueError(f"unknown transform {transform!r}")


def block_totals(values: Sequence[float], width: int) -> list[float]:
    """Sums over consecutive half-open blocks [k*width, (k+1)*width)."""
    array = np.asarray(values, dtype=np.float64)
    if len(array) % width:
        raise ValueError("vector length is not a multiple of the block width")
    return [float(v) for v in array.reshape(-1, width).sum(axis=1)]


# ---------------------------------------------------------------------------
# SQL rotation (same structure as er.rotate_measures; mapping from this module)
# ---------------------------------------------------------------------------


def rotate_measures(connection: duckdb.DuckDBPyConnection, sources: er.SourceFiles, spec: er.WindowSpec, layout: er.Layout, *,
                    transform: str, offsets_relation: str = "b3_offsets") -> er.MeasureVectors:
    mapped = mapped_index_sql(transform, layout)
    window = f"s.minute_start >= {er._ts(spec.start)} AND s.minute_start < {er._ts(spec.end)}"
    index = f"date_diff('minute', {er._ts(spec.start)}, s.minute_start)"
    sql = f"""WITH tok AS (
            SELECT {mapped} AS mi, sum(request_count) AS r, sum(it_tokens_sum) AS it, sum(ot_tokens_sum) AS ot
            FROM (SELECT {index} AS minute_index, s.request_count, s.it_tokens_sum, s.ot_tokens_sum, o.*
                  FROM read_parquet({er._files(sources.primary)}) AS s JOIN {offsets_relation} AS o USING (user_id) WHERE {window})
            GROUP BY 1),
        off AS (
            SELECT {mapped} AS mi, sum(offered_request_count) AS q, sum(jointly_missing_it_ot_requests) AS m
            FROM (SELECT {index} AS minute_index, s.offered_request_count, s.jointly_missing_it_ot_requests, o.*
                  FROM read_parquet({er._files(sources.offered)}) AS s JOIN {offsets_relation} AS o USING (user_id) WHERE {window})
            GROUP BY 1),
        grid AS (SELECT range AS mi FROM range({layout.minutes}))
        SELECT grid.mi, coalesce(tok.r, 0)::BIGINT, coalesce(tok.it, 0)::DOUBLE, coalesce(tok.ot, 0)::DOUBLE,
               coalesce(off.q, 0)::BIGINT, coalesce(off.m, 0)::BIGINT
        FROM grid LEFT JOIN tok USING (mi) LEFT JOIN off USING (mi) ORDER BY grid.mi"""
    result = connection.execute(sql).fetchnumpy()
    names = list(result)
    if len(result[names[0]]) != layout.minutes or not np.array_equal(result[names[0]], np.arange(layout.minutes)):
        raise RuntimeError("rotation did not return the complete observation-minute grid")
    return er.MeasureVectors(
        request_count=result[names[1]].tolist(),
        it_tokens=result[names[2]].astype(np.float64).tolist(),
        ot_tokens=result[names[3]].astype(np.float64).tolist(),
        offered_request_count=result[names[4]].tolist(),
        missing_token_request_count=result[names[5]].tolist(),
    )


def period_records(experiment: str, layout: er.Layout, vectors: er.MeasureVectors, periods: Sequence[str]):
    records = []
    for period in periods:
        first, last = er.period_range(layout, period)
        part = vectors if period == "full" else vectors.sliced(first, last)
        transition = layout.transition_range if period == "full" else None
        records.append((experiment, period, part, er.vector_metrics(part, transition)))
    return records


MEASURE_ATTRIBUTES = (("request_count", "request_count"), ("it_tokens_sum", "it_tokens"), ("ot_tokens_sum", "ot_tokens"),
                      ("offered_request_count", "offered_request_count"), ("missing_token_request_count", "missing_token_request_count"))


def invariant_reference(vectors: er.MeasureVectors) -> dict[str, dict[str, list[float]]]:
    return {
        "hourly": {column: block_totals(getattr(vectors, attribute), HOUR_MINUTES) for column, attribute in MEASURE_ATTRIBUTES},
        "daily": {column: block_totals(getattr(vectors, attribute), DAY_MINUTES) for column, attribute in MEASURE_ATTRIBUTES},
    }


def implementation_fingerprint() -> str:
    parts = [
        Path(__file__).read_text(encoding="utf-8"),
        er.implementation_fingerprint(),
        inspect.getsource(catalog._derived_seed),
        str(ENGINE_FORMAT_VERSION),
    ]
    return hashlib.sha256("\n\0\n".join(parts).encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SavedRun:
    """The completed run whose offsets and account order this window must reproduce."""

    path: Path
    order_scope: str  # "full" (round-2 / Gate D tiered order) or "primary_tier" (round-1 ascending primary order)


class TemporalScaleEngine(er.ExpandedRotationEngine):
    kind = ENGINE_KIND

    def __init__(self, spec: er.WindowSpec, sources: er.SourceFiles, saved: SavedRun, *,
                 projected_temp_limit_bytes: int = 27 * 10**9, projected_temp_fixed_bytes: int = int(1.25 * 10**9)):
        self.spec = spec
        self.sources = sources
        self.saved = saved
        self.layout = window_layout(spec)
        self.projected_temp_limit_bytes = projected_temp_limit_bytes
        self.projected_temp_bytes_per_row = 0.0
        self.projected_temp_fixed_bytes = projected_temp_fixed_bytes
        self.account_order: tuple[str, ...] = ()
        self.top10: tuple[str, ...] = ()
        self.real: dict[str, er.MeasureVectors] = {}

    # -- saved-run compatibility --------------------------------------------------
    def saved_reference(self, ordering: Mapping[str, Any]) -> dict[str, Any]:
        path = Path(self.saved.path)
        identity = json.loads((path / "run_identity.json").read_text())
        saved_seed = identity["seed_configuration"]["master_seed"]
        saved_order = identity["account_ordering"]
        if saved_seed != self.spec.master_seed:
            raise runner.IncompatibleRunError(f"master seed {self.spec.master_seed} differs from the saved run's {saved_seed}")
        saved_window = identity["window"]
        if (saved_window["start_inclusive"], saved_window["end_exclusive"]) != (self.spec.start.isoformat(), self.spec.end.isoformat()):
            raise runner.IncompatibleRunError("window differs from the saved run")
        if self.saved.order_scope == "full":
            ok = ordering["sha256"] == saved_order["sha256"] and ordering["tier_counts"] == saved_order["tier_counts"]
            compared = {"new_sha256": ordering["sha256"], "saved_sha256": saved_order["sha256"], "scope": "full tiered order"}
        elif self.saved.order_scope == "primary_tier":
            ok = ordering["tier_sha256"]["primary"] == saved_order["sha256"] and ordering["tier_counts"]["primary"] == saved_order["count"]
            compared = {"new_primary_tier_sha256": ordering["tier_sha256"]["primary"], "saved_sha256": saved_order["sha256"],
                        "scope": "primary tier (saved round-1 order is ascending primary user_id); later tiers append accounts "
                                 "and do not change primary offsets"}
        else:
            raise ValueError(f"unknown order scope {self.saved.order_scope!r}")
        if not ok:
            raise runner.IncompatibleRunError(f"account order does not match the saved run: {compared}")
        streams = identity["seed_configuration"].get("streams")
        return {"path": str(path.resolve()), "run_identity_sha256": runner.sha256_file(path / "run_identity.json"),
                "run_complete_sha256": runner.sha256_file(path / "RUN_COMPLETE.json"), "master_seed": saved_seed,
                "saved_streams": streams, "account_order_check": compared | {"match": True}}

    def _compute_real(self, connection: duckdb.DuckDBPyConnection) -> dict[str, er.MeasureVectors]:
        self._register_offsets(connection, {})
        return {PRIMARY: rotate_measures(connection, self.sources, self.spec, self.layout, transform="real")}

    def _register_offsets(self, connection: duckdb.DuckDBPyConnection, offsets: Mapping[str, Sequence[int]]) -> None:
        table = er.offsets_table(self.account_order, offsets, self.top10, None)
        connection.register("b3_offsets_input", table)
        try:
            connection.execute("CREATE OR REPLACE TEMP TABLE b3_offsets AS SELECT * FROM b3_offsets_input")
        finally:
            connection.unregister("b3_offsets_input")

    def build_identity(self, connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        spec, layout = self.spec, self.layout
        source_description = self._verify_sources()
        summaries = self._summaries(connection)
        self.account_order, ordering = self._account_order(connection)
        saved = self.saved_reference(ordering)
        self.top10 = tuple(item["user_id"] for item in self._top10(connection))
        projected = self._projected_temp(summaries)
        if projected > self.projected_temp_limit_bytes:
            raise RuntimeError(f"projected temp {projected} exceeds {self.projected_temp_limit_bytes}")
        self.real = self._compute_real(connection)
        vectors = self.real[PRIMARY]
        totals = er._totals(vectors)
        expected = summaries[PRIMARY]
        if (totals["request_count"], totals["input_tokens"], totals["output_tokens"]) != (
                expected["request_count"], expected["input_tokens"], expected["output_tokens"]):
            raise RuntimeError("real vector does not conserve the derivative totals")
        if (totals["offered_request_count"], totals["missing_token_request_count"]) != (
                summaries["offered"]["offered_request_count"], summaries["offered"]["missing_token_request_count"]):
            raise RuntimeError("real offered vector does not conserve the offered derivative totals")
        real_rows, period_totals = [], {}
        for experiment, period, part, metrics in period_records("real", layout, vectors, real_periods(layout)):
            real_rows.append({"experiment": experiment, "period": period, **metrics})
            period_totals[period] = er._totals(part)
        identity = {
            "engine": {"kind": ENGINE_KIND, "format_version": ENGINE_FORMAT_VERSION},
            "runner_format_version": runner.RUNNER_FORMAT_VERSION,
            "window": {"name": spec.name, "start_inclusive": spec.start.isoformat(), "end_exclusive": spec.end.isoformat(),
                       "minutes": layout.minutes, "days": layout.days, "day_minutes": spec.day_minutes, "weeks": layout.weeks,
                       "hours": layout.minutes // HOUR_MINUTES},
            "regime_partition": None if spec.regime is None else {
                "pre_transition": [spec.start.isoformat(), spec.regime.transition_start.isoformat()],
                "transition_day": [spec.regime.transition_start.isoformat(), spec.regime.transition_end.isoformat()],
                "post_transition": [spec.regime.transition_end.isoformat(), spec.end.isoformat()],
                "minutes": {"pre": layout.pre_minutes, "transition": layout.transition_minutes, "post": layout.post_minutes},
                "observed_discontinuity": spec.regime.observed_discontinuity,
                "status": "kept only so that full-period statistics carry the same transition-day metrics as the saved run; "
                          "Step 9 rotations never move demand across days",
            },
            "sources": source_description,
            "derivative_summaries": summaries,
            "seed_configuration": {"master_seed": spec.master_seed, "rng": RNG_DESCRIPTION, "streams": list(needed_streams(spec)),
                                   "derived_offsets": {"within_hour": "within_day mod 60"},
                                   "draw_identity": "draw content depends only on this identity and the non-negative integer draw_index"},
            "saved_run_reference": saved,
            "account_ordering": ordering,
            "top10_primary_input_accounts": [{"user_id": u} for u in self.top10],
            "dominant_account": None,
            "methodology": {
                "experiments": [asdict(er.ExperimentDefinition(name, EXPERIMENTS[name].transform, PRIMARY, None, True))
                                | {"role": EXPERIMENTS[name].role} for name in spec.experiments],
                "offset_distributions": {name: OFFSET_DISTRIBUTIONS[name] for name in spec.experiments},
                "joint_movement": "request_count, it_tokens_sum, ot_tokens_sum, offered_request_count and missing_token_request_count "
                                  "move with the same account offset",
                "p99": er.P99_DEFINITION,
                "busiest_set": "ceil(n/100) minutes by value descending, ties to the earlier minute",
                "expected_groups": [list(item) for item in expected_groups(spec, layout)],
                "real_periods": list(real_periods(layout)),
                "blocks": "hours [60k, 60(k+1)) and days [1440k, 1440(k+1)) from the window start, half-open",
            },
            "real_statistics": real_rows,
            "validation_reference": {PRIMARY: {"period_totals": period_totals, "transition_day_sha256": None,
                                               "transition_day_tokens_sha256": None}},
            "invariant_reference": invariant_reference(vectors),
            "resources": {"projected_temp_bytes": projected, "projected_temp_limit_bytes": self.projected_temp_limit_bytes},
            "output_schema": {"vectors": er.VECTOR_SCHEMA.to_string(), "statistics": er.STATISTICS_SCHEMA.to_string()},
            "implementation": {"fingerprint_sha256": implementation_fingerprint(),
                               "expanded_rotation_fingerprint_sha256": er.implementation_fingerprint(),
                               "python": f"{sys.version_info.major}.{sys.version_info.minor}", "duckdb": duckdb.__version__,
                               "pyarrow": pa.__version__},
        }
        return json.loads(json.dumps(identity, default=runner._json_default))

    def write_real_vectors(self, path: Path) -> None:
        records = period_records("real", self.layout, self.real[PRIMARY], real_periods(self.layout))
        vectors_table, _ = er.build_tables(records, draw_index=-1, start=self.spec.start, layout=self.layout)
        temporary = path.with_name(f".{path.name}.tmp")
        pq.write_table(vectors_table, temporary, compression="zstd")
        runner._fsync_file(temporary)
        temporary.replace(path)

    def compute_records(self, connection: duckdb.DuckDBPyConnection, draw_index: int):
        offsets = make_offsets(self.account_order, master_seed=self.spec.master_seed, draw_index=draw_index, spec=self.spec,
                               layout=self.layout)
        self._register_offsets(connection, offsets)
        records = []
        for name in self.spec.experiments:
            vectors = rotate_measures(connection, self.sources, self.spec, self.layout, transform=EXPERIMENTS[name].transform)
            records.extend(period_records(name, self.layout, vectors, period_labels(name, self.layout)))
        return records

    def compute_draw(self, connection: duckdb.DuckDBPyConnection, identity: dict[str, Any], draw_index: int):
        return er.build_tables(self.compute_records(connection, draw_index), draw_index=draw_index, start=self.spec.start,
                               layout=self.layout)

    def validate_tables(self, vectors: pa.Table, statistics: pa.Table, *, draw_index: int, identity: dict[str, Any]) -> dict[str, Any]:
        return validate_tables(vectors, statistics, draw_index=draw_index, identity=identity)


# ---------------------------------------------------------------------------
# Checkpoint validation (identity-driven; needs no data access)
# ---------------------------------------------------------------------------


def validate_tables(vectors: pa.Table, statistics: pa.Table, *, draw_index: int, identity: dict[str, Any]) -> dict[str, Any]:
    """The expanded-engine checks (schema, grid, recomputed statistics, exact conservation) plus Step 9 invariants."""
    result = er.validate_tables(vectors, statistics, draw_index=draw_index, identity=identity)
    reference = identity["invariant_reference"]
    frame = vectors.to_pandas()
    transforms = {item["name"]: item["transform"] for item in identity["methodology"]["experiments"]}
    checked = []
    for (experiment, period), part in frame.groupby(["experiment", "period"], sort=False):
        for column, _ in MEASURE_ATTRIBUTES:
            values = part[column].to_numpy(dtype=np.float64)
            if np.any(values < 0):
                er._fail(f"{experiment}/{period}/{column} has negative values")
        if period != "full":
            continue
        scales = {"within_hour": ("hourly", "daily"), "within_day": ("daily",)}.get(transforms[experiment], ())
        for scale in scales:
            width = HOUR_MINUTES if scale == "hourly" else DAY_MINUTES
            for column, _ in MEASURE_ATTRIBUTES:
                if block_totals(part[column].to_numpy(dtype=np.float64), width) != reference[scale][column]:
                    er._fail(f"{experiment} failed exact {scale} conservation for {column}")
            checked.append(f"{experiment}:{scale}")
    # weekly period vectors must be exact slices of the full vector
    for experiment in transforms:
        parts = {p: g for (e, p), g in frame.groupby(["experiment", "period"], sort=False) if e == experiment}
        if "first_half" in parts:
            for column, _ in MEASURE_ATTRIBUTES:
                joined = np.concatenate([parts["first_half"][column].to_numpy(), parts["second_half"][column].to_numpy()])
                if not np.array_equal(joined, parts["full"][column].to_numpy()):
                    er._fail(f"{experiment} weekly vectors do not recombine to the full vector")
    result["temporal_invariants"] = {"exact": checked}
    return result


# ---------------------------------------------------------------------------
# Runner glue
# ---------------------------------------------------------------------------


def run(engine: TemporalScaleEngine, config: runner.RunnerConfig, run_directory: Path, *, target_draws: int, **options: Any) -> dict[str, Any]:
    result = runner.run_checkpointed_rotation(config, run_directory, target_draws=target_draws, engine=engine, **options)
    if engine.real:
        engine.write_real_vectors(Path(run_directory) / REAL_VECTOR_FILE)
    return result


def read_status(run_directory: Path, *, verify: bool = False) -> dict[str, Any]:
    return runner.read_run_status(run_directory, verify=verify, validator=validate_tables)


# ---------------------------------------------------------------------------
# Expected variance under the rotations (exact identities; see research_notes Step 9 proposal)
# ---------------------------------------------------------------------------


def pvar(values: Sequence[float]) -> float:
    array = np.asarray(values, dtype=np.float64)
    return float(np.mean((array - array.mean()) ** 2))


def within_block_variance(values: Sequence[float], width: int) -> float:
    """Population variance of x minus its block means (blocks of ``width``), divided by n."""
    array = np.asarray(values, dtype=np.float64)
    blocks = array.reshape(-1, width)
    return float(((blocks - blocks.mean(axis=1, keepdims=True)) ** 2).sum() / len(array))


def expected_variance(aggregate: Sequence[float], sum_account_within: float, width: int) -> dict[str, float]:
    """E[Var(S_rot)] = Var(S) - (Var_within(S) - sum_a Var_within(x_a)) for independent uniform circular block phases.

    ``sum_account_within`` is sum over accounts of each account's within-block variance (divided by n).
    """
    total = pvar(aggregate)
    within = within_block_variance(aggregate, width)
    net = within - sum_account_within
    return {"real_variance": total, "aggregate_within_block_variance": within, "sum_account_within_block_variance": sum_account_within,
            "within_block_net_covariance": net, "expected_variance": total - net}


def sparse_account_within(connection: duckdb.DuckDBPyConnection, files: Sequence[Path], spec: er.WindowSpec, column: str,
                          width: int, n: int) -> float:
    """sum_a [sum_m x^2 - sum_blocks C^2 / width] / n from sparse account-minute rows (no densification)."""
    where = f"minute_start >= {er._ts(spec.start)} AND minute_start < {er._ts(spec.end)}"
    index = f"date_diff('minute', {er._ts(spec.start)}, minute_start)"
    row = connection.execute(
        f"""WITH r AS (SELECT user_id, {index} AS m, sum({column})::DOUBLE AS x FROM read_parquet({er._files(files)})
                       WHERE {where} GROUP BY 1, 2),
                 c AS (SELECT user_id, m // {width} AS b, sum(x) AS c FROM r GROUP BY 1, 2)
            SELECT (SELECT sum(x * x) FROM r), (SELECT sum(c * c) FROM c)""").fetchone()
    return float((row[0] or 0.0) - (row[1] or 0.0) / width) / n
