"""Independent post-run validation of a Step 5 B3 expanded-window rotation run.

Generalized from the B3b performance-pilot validator.  It reads only a run
directory, the derivative files the run used, and an independent reference
for the real workload (in the empirical runs: the B2 minute grids and the B2
diagnostics, which were produced by different code from the same
derivatives).  It never modifies the run.

Every check carries the basis on which it rests:

* ``identity``: run identity versus the approved window specification;
* ``runner_verification``: checkpoint checksums, run identity and recomputed
  statistics (the runner's own verification code);
* ``saved_vectors_vs_reference``: saved vectors versus the independent
  reference minute grid and totals;
* ``saved_vectors_vs_independent_subset_rotation``: saved vector differences
  versus an independent numpy implementation of each transformation, applied
  to the small set of account rows that should explain that difference
  (held accounts, rows between the two input caps, and rows whose
  offered-minus-missing count exceeds the included count);
* ``independent_statistics``: p99, maximum and totals recomputed with numpy
  from the saved vectors;
* ``algorithm_and_synthetic_tests``: properties that aggregate vectors cannot
  establish and that rest on the transformation algorithm (a per-account
  bijection of minutes) and on the synthetic tests: per-account
  conservation for every account, and per-account non-crossing of week and
  regime boundaries.  Aggregate vectors establish only necessary conditions
  (totals per period and interval, an exactly preserved fixed day).
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
from pathlib import Path
from typing import Any, Mapping, Sequence

import duckdb
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from src import expanded_rotation as er
from src.checkpointed_rotation import STATISTICS_FILE, VECTOR_FILE, RunPaths

COLUMNS = ("request_count", "it_tokens_sum", "ot_tokens_sum", "offered_request_count", "missing_token_request_count")
TOKEN_COLUMNS = ("request_count", "it_tokens_sum", "ot_tokens_sum")
OFFERED_COLUMNS = ("offered_request_count", "missing_token_request_count")
STATISTIC_PREFIX = {
    "request_count": "request_count",
    "it_tokens_sum": "input_tokens",
    "ot_tokens_sum": "output_tokens",
    "offered_request_count": "offered_request_count",
    "missing_token_request_count": "missing_token_request_count",
}
ALGORITHMIC_PROPERTIES = (
    "per-account conservation for every account (each transformation is a per-account bijection of minutes)",
    "no account-minute row crosses a week boundary under within-week rotation",
    "no account-minute row crosses a regime interval boundary; transition-day rows are not moved",
    "offsets are a function of (master seed, draw, stream, account position) only",
)


@dataclass(frozen=True)
class Reference:
    """Independent reference for one window's real workload.

    ``grid[scenario][column]`` is the real per-minute vector over the whole
    window (scenarios ``primary`` with all five columns and ``sensitivity``
    with the three token columns).  ``totals`` has the same shape with window
    totals.  ``populations`` has ``primary``, ``sensitivity`` (primary plus
    sensitivity-only) and ``offered`` (all offered-valid) distinct accounts.
    ``zero_minutes`` has ``primary_workload`` and ``offered``.
    """

    grid: Mapping[str, Mapping[str, np.ndarray]]
    totals: Mapping[str, Mapping[str, float]]
    populations: Mapping[str, int]
    zero_minutes: Mapping[str, int]


@dataclass
class Report:
    checks: list[dict[str, Any]] = field(default_factory=list)

    def add(self, name: str, ok: bool, basis: str, detail: Any = None) -> None:
        self.checks.append({"check": name, "ok": bool(ok), "basis": basis, "detail": detail})

    @property
    def ok(self) -> bool:
        return all(item["ok"] for item in self.checks)

    def failed(self) -> list[str]:
        return [item["check"] for item in self.checks if not item["ok"]]


def p99(values: np.ndarray) -> float:
    """x_(ceil(0.99 n)) of the ascending order statistics."""
    n = len(values)
    return float(np.sort(values)[-(-99 * n // 100) - 1])


def mapped(transform: str, minutes: np.ndarray, account: np.ndarray, fixed: np.ndarray,
           offsets: Mapping[str, np.ndarray], layout: er.Layout) -> np.ndarray:
    """Independent numpy implementation of the approved minute mappings."""
    n = layout.minutes
    if transform == "real":
        return minutes.copy()
    if transform == "whole_day":
        out = (minutes + offsets["whole_day"][account]) % n
    elif transform == "random_minute":
        out = (minutes + offsets["whole_day"][account] + offsets["within_day"][account]) % n
    elif transform == "within_week":
        width = layout.week_minutes
        week = minutes // width
        shift = np.zeros_like(minutes)
        for k in range(layout.weeks):
            mask = week == k
            shift[mask] = offsets[er.week_label(k)][account[mask]]
        out = week * width + (minutes - week * width + shift) % width
    elif transform == "regime_whole_day":
        pre_length, post_length = layout.pre_minutes, layout.post_minutes
        boundary = pre_length + layout.transition_minutes
        out = minutes.copy()
        pre, post = minutes < pre_length, minutes >= boundary
        out[pre] = (minutes[pre] + offsets["regime_pre"][account[pre]]) % pre_length
        out[post] = boundary + (minutes[post] - boundary + offsets["regime_post"][account[post]]) % post_length
    else:
        raise ValueError(f"unknown transform {transform!r}")
    return np.where(fixed, minutes, out)


@dataclass(frozen=True)
class RowSet:
    """Account-minute rows with precomputed account positions."""

    user_id: np.ndarray
    minute_index: np.ndarray
    account_index: np.ndarray
    values: Mapping[str, np.ndarray]

    def __len__(self) -> int:
        return len(self.user_id)

    def rotate(self, transform: str, fixed_accounts: set[str], offsets: Mapping[str, np.ndarray], layout: er.Layout) -> dict[str, np.ndarray]:
        fixed = np.array([user in fixed_accounts for user in self.user_id], dtype=bool) if fixed_accounts else np.zeros(len(self), dtype=bool)
        target = mapped(transform, self.minute_index, self.account_index, fixed, offsets, layout)
        result = {}
        for name, values in self.values.items():
            vector = np.zeros(layout.minutes, dtype=np.float64)
            np.add.at(vector, target, values)
            result[name] = vector
        return result


def _row_set(keys: Sequence[tuple[str, int]], values: Mapping[str, Sequence[float]], order_index: Mapping[str, int]) -> RowSet:
    users = np.array([key[0] for key in keys], dtype=object)
    return RowSet(
        user_id=users,
        minute_index=np.array([key[1] for key in keys], dtype=np.int64),
        account_index=np.array([order_index[user] for user in users], dtype=np.int64),
        values={name: np.asarray(column, dtype=np.float64) for name, column in values.items()},
    )


class _Data:
    """Window-restricted reads of the derivative files (independent SQL, no engine code)."""

    def __init__(self, con: duckdb.DuckDBPyConnection, spec: er.WindowSpec):
        self.con = con
        self.start = er._ts(spec.start)
        self.where = f"minute_start >= {er._ts(spec.start)} AND minute_start < {er._ts(spec.end)}"

    def per_account(self, files: Sequence[Path], expression: str) -> dict[str, float]:
        return dict(self.con.execute(
            f"SELECT user_id, sum({expression}) FROM read_parquet({er._files(files)}) WHERE {self.where} GROUP BY 1").fetchall())

    def rows(self, files: Sequence[Path], columns: Mapping[str, str], accounts: set[str]) -> dict[tuple[str, int], np.ndarray]:
        if not accounts:
            return {}
        self.con.register("validation_accounts", pd.DataFrame({"user_id": sorted(accounts)}))
        try:
            select = ", ".join(f"sum({expression})::DOUBLE AS {name}" for name, expression in columns.items())
            result = self.con.execute(
                f"""SELECT user_id, date_diff('minute', {self.start}, minute_start) AS minute_index, {select}
                    FROM read_parquet({er._files(files)}) WHERE {self.where}
                      AND user_id IN (SELECT user_id FROM validation_accounts) GROUP BY 1, 2"""
            ).fetchnumpy()
        finally:
            self.con.unregister("validation_accounts")
        stacked = np.column_stack([result[name] for name in columns]) if len(result["user_id"]) else np.zeros((0, len(columns)))
        return {(user, int(minute)): stacked[i] for i, (user, minute) in enumerate(zip(result["user_id"], result["minute_index"]))}


def _difference(positive: Mapping[tuple[str, int], np.ndarray], negative: Mapping[tuple[str, int], np.ndarray],
                names: Sequence[str], order_index: Mapping[str, int]) -> RowSet:
    """Row-wise positive minus negative, keeping only nonzero rows."""
    combined: dict[tuple[str, int], np.ndarray] = {}
    for key, values in positive.items():
        combined[key] = values.astype(np.float64).copy()
    for key, values in negative.items():
        combined[key] = combined.get(key, np.zeros(len(names))) - values
    keys = sorted(key for key, values in combined.items() if np.any(values != 0))
    return _row_set(keys, {name: [combined[key][k] for key in keys] for k, name in enumerate(names)}, order_index)


def _saved_groups(table: pd.DataFrame) -> dict[tuple[str, str], dict[str, np.ndarray]]:
    groups = {}
    for (experiment, period), part in table.groupby(["experiment", "period"], sort=False):
        groups[(experiment, period)] = {column: part[column].to_numpy() for column in COLUMNS} | {"minute": part["minute_start"].to_numpy()}
    return groups


def validate_run(
    run_dir: Path,
    spec: er.WindowSpec,
    sources: er.SourceFiles,
    reference: Reference,
    *,
    expected_draws: int,
    con: duckdb.DuckDBPyConnection | None = None,
) -> dict[str, Any]:
    """Validate every draw 0..expected_draws-1 of a completed run; returns a JSON-ready report."""
    run_dir = Path(run_dir)
    report = Report()
    layout = er.window_layout(spec)
    identity = json.loads((run_dir / "run_identity.json").read_text())

    # -- provenance and identity ---------------------------------------------------------------
    report.add("window_seed_experiments",
               identity["window"]["start_inclusive"] == spec.start.isoformat()
               and identity["window"]["end_exclusive"] == spec.end.isoformat()
               and identity["seed_configuration"]["master_seed"] == spec.master_seed
               and [item["name"] for item in identity["methodology"]["experiments"]] == list(spec.experiments),
               "identity", {"seed": identity["seed_configuration"]["master_seed"], "experiments": list(spec.experiments)})
    partition = identity["regime_partition"]
    report.add("partition_boundaries", (partition is None) == (spec.regime is None) and (
        partition is None or (
            partition["transition_day"] == [spec.regime.transition_start.isoformat(), spec.regime.transition_end.isoformat()]
            and partition["minutes"] == {"pre": layout.pre_minutes, "transition": layout.transition_minutes, "post": layout.post_minutes})),
        "identity", partition and partition["minutes"])
    expected_sha = sources.expected_sha256 or {}
    report.add("source_checksums_match_expected",
               all((entry["sha256"] == expected_sha.get(entry["path"]) and entry["expected_sha256_verified"])
                   if expected_sha else entry["sha256"] == er._sha256(Path(entry["path"]))
                   for kind in identity["sources"].values() for entry in kind),
               "runner_verification", {"expected_checksums_supplied": bool(expected_sha)})
    status = er.read_status(run_dir, verify=True)
    report.add("checkpoints_verified",
               status["run_complete_verified"] and status["verified_valid_draws"] == list(range(expected_draws))
               and not status["verified_rejected_draws"],
               "runner_verification", {"valid": len(status["verified_valid_draws"]), "rejected": status["verified_rejected_draws"]})

    own_connection = con is None
    if own_connection:
        con = duckdb.connect()
        con.execute("SET threads = 1")
        con.execute("SET memory_limit = '2GB'")
    try:
        engine = er.ExpandedRotationEngine(spec, sources)
        order, ordering = engine._account_order(con)
        report.add("account_order_matches_identity",
                   ordering["sha256"] == identity["account_ordering"]["sha256"]
                   and ordering["tier_counts"] == identity["account_ordering"]["tier_counts"],
                   "identity", ordering["tier_counts"])
        tiers = ordering["tier_counts"]
        report.add("eligible_populations_match_reference",
                   tiers["primary"] == reference.populations["primary"]
                   and tiers["primary"] + tiers["sensitivity_only"] == reference.populations["sensitivity"]
                   and sum(tiers.values()) == reference.populations["offered"],
                   "saved_vectors_vs_reference", tiers)
        order_index = {user: index for index, user in enumerate(order)}

        # -- real vectors versus the independent reference grid ----------------------------------
        real_table = pq.read_table(run_dir / er.REAL_VECTOR_FILE).to_pandas()
        for name, scenario in (("real", "primary"), ("real_cap163840", "sensitivity")):
            part = real_table[(real_table.experiment == name) & (real_table.period == "full")]
            if part.empty:
                continue
            same = len(part) == layout.minutes and all(
                np.array_equal(part[column].to_numpy(dtype=np.float64), np.asarray(reference.grid[scenario][column], dtype=np.float64))
                for column in reference.grid[scenario])
            report.add(f"{name}_vector_equals_reference_grid", same, "saved_vectors_vs_reference")
        grid = reference.grid
        zero_primary = int((np.asarray(grid["primary"]["request_count"]) == 0).sum())
        zero_offered = int((np.asarray(grid["primary"]["offered_request_count"]) == 0).sum())
        report.add("zero_demand_minutes_match_reference",
                   zero_primary == reference.zero_minutes["primary_workload"] and zero_offered == reference.zero_minutes["offered"],
                   "saved_vectors_vs_reference", {"zero_primary_workload_minutes": zero_primary, "zero_offered_minutes": zero_offered})
        report.add("reference_grid_totals_consistent",
                   all(float(np.asarray(grid[s][c], dtype=np.float64).sum()) == float(reference.totals[s][c])
                       for s in grid for c in grid[s]),
                   "saved_vectors_vs_reference")

        # -- small row sets for the independent subset rotations ----------------------------------
        data = _Data(con, spec)
        primary_requests = data.per_account(sources.primary, "request_count")
        primary_input = data.per_account(sources.primary, "it_tokens_sum")
        sensitivity_requests = data.per_account(sources.sensitivity, "request_count")
        sensitivity_input = data.per_account(sources.sensitivity, "it_tokens_sum")
        offered_valid = data.per_account(sources.offered, "offered_request_count - jointly_missing_it_ot_requests")
        report.add("offered_minus_missing_at_least_included_per_account",
                   all(value >= primary_requests.get(user, 0) for user, value in offered_valid.items())
                   and set(primary_requests) <= set(offered_valid),
                   "saved_vectors_vs_independent_subset_rotation")
        residual_accounts = {user for user, value in offered_valid.items() if value != primary_requests.get(user, 0)}
        between_cap_accounts = {user for user in sensitivity_requests
                                if sensitivity_requests[user] != primary_requests.get(user, 0)
                                or sensitivity_input[user] != primary_input.get(user, 0.0)}
        tokens = {name: name for name in TOKEN_COLUMNS}
        offered_columns = {"offered_request_count": "offered_request_count", "missing_token_request_count": "jointly_missing_it_ot_requests"}
        residual = _difference(
            data.rows(sources.offered, {"v": "offered_request_count - jointly_missing_it_ot_requests"}, residual_accounts),
            data.rows(sources.primary, {"v": "request_count"}, residual_accounts), ["v"], order_index)
        between_caps = _difference(data.rows(sources.sensitivity, tokens, between_cap_accounts),
                                   data.rows(sources.primary, tokens, between_cap_accounts), list(TOKEN_COLUMNS), order_index)
        top10 = [item["user_id"] for item in identity["top10_primary_input_accounts"]]
        fixed_sets = {"top10": set(top10), "dominant": {spec.dominant_account} if spec.dominant_account else set()}
        fixed_rows: dict[str, tuple[RowSet, RowSet]] = {}
        for label, accounts in fixed_sets.items():
            if accounts:
                token_rows = data.rows(sources.primary, tokens, accounts)
                offered_rows = data.rows(sources.offered, offered_columns, accounts)
                fixed_rows[label] = (
                    _row_set(sorted(token_rows), {n: [token_rows[k][i] for k in sorted(token_rows)] for i, n in enumerate(TOKEN_COLUMNS)}, order_index),
                    _row_set(sorted(offered_rows), {n: [offered_rows[k][i] for k in sorted(offered_rows)] for i, n in enumerate(OFFERED_COLUMNS)}, order_index),
                )
        subset_sizes = {
            "residual_accounts": len(residual_accounts), "residual_rows": len(residual),
            "residual_requests": float(residual.values["v"].sum()) if len(residual) else 0.0,
            "between_cap_accounts": len(between_cap_accounts), "between_cap_rows": len(between_caps),
            **{f"{label}_rows": [len(a), len(b)] for label, (a, b) in fixed_rows.items()},
        }
        top10_in_primary = all(user in primary_requests for user in top10) and len(set(top10)) == len(top10) == min(10, len(primary_requests))
        report.add("top10_identity_is_window_top10_by_primary_input",
                   top10_in_primary and set(top10) == set(sorted(primary_input, key=lambda u: (-primary_input[u], u))[:len(top10)]),
                   "saved_vectors_vs_independent_subset_rotation", top10)

        # -- per-draw checks ---------------------------------------------------------------------------
        groups = er.expected_groups(spec, layout)
        paths = RunPaths(run_dir)
        failures: dict[str, list[int]] = {}

        def record(name: str, draw: int, ok: bool) -> None:
            failures.setdefault(name, [])
            if not ok:
                failures[name].append(draw)

        offered_experiments = [e for e in spec.experiments if er.EXPERIMENTS[e].offered]
        verified = set(status["verified_valid_draws"])
        checked = [draw for draw in range(expected_draws) if draw in verified]  # unverified draws already fail above
        for draw in checked:
            directory = paths.draw_directory(draw)
            saved = _saved_groups(pq.read_table(directory / VECTOR_FILE).to_pandas())
            stats = pq.read_table(directory / STATISTICS_FILE).to_pandas().set_index(["experiment", "period"])
            offsets = {k: np.asarray(v, dtype=np.int64) for k, v in er.make_offsets(
                order, master_seed=spec.master_seed, draw_index=draw, spec=spec, layout=layout).items()}
            record("group_coverage", draw, list(saved) == groups and list(stats.index) == groups)
            record("minute_grids_complete", draw, all(
                np.array_equal((g["minute"] - np.datetime64(spec.start)).astype("timedelta64[m]").astype(np.int64),
                               np.arange(*er.period_range(layout, key[1]))) for key, g in saved.items()))
            statistics_ok, conservation_ok, null_ok = True, True, True
            for key, g in saved.items():
                row = stats.loc[key]
                definition = er.EXPERIMENTS[key[0]]
                for column, prefix in STATISTIC_PREFIX.items():
                    values = g[column]
                    if column in OFFERED_COLUMNS and not definition.offered:
                        null_ok &= bool(pd.isna(values).all())
                        continue
                    values = values.astype(np.float64)
                    statistics_ok &= (float(values.sum()) == float(row[f"{prefix}_total"])
                                      and p99(values) == float(row[f"{prefix}_p99"]) and float(values.max()) == float(row[f"{prefix}_max"]))
                    if key[1] == "full":
                        conservation_ok &= float(values.sum()) == float(reference.totals[definition.scenario][column])
            record("independent_p99_max_totals", draw, statistics_ok)
            record("global_conservation_vs_reference_totals", draw, conservation_ok)
            record("offered_columns_null_for_non_offered_experiments", draw, null_ok)
            week_ok, regime_ok = True, True
            for key, g in saved.items():
                definition = er.EXPERIMENTS[key[0]]
                ref = grid[definition.scenario]
                if definition.transform == "within_week" and key[1] != "full":
                    first, last = er.period_range(layout, key[1])
                    week_ok &= all(float(g[c].astype(np.float64).sum()) == float(np.asarray(ref[c][first:last], dtype=np.float64).sum()) for c in ref)
                if definition.transform == "regime_whole_day" and key[1] == "full":
                    first, last = layout.transition_range
                    regime_ok &= all(np.array_equal(g[c][first:last].astype(np.float64), np.asarray(ref[c][first:last], dtype=np.float64)) for c in ref)
                    regime_ok &= all(float(g[c][a:b].astype(np.float64).sum()) == float(np.asarray(ref[c][a:b], dtype=np.float64).sum())
                                     for c in ref for a, b in ((0, first), (last, layout.minutes)))
            if layout.weeks:
                record("weekly_totals_preserved", draw, week_ok)
            if layout.transition_range:
                record("transition_day_exact_and_interval_totals", draw, regime_ok)
            shared_ok = True
            for experiment in offered_experiments:
                definition = er.EXPERIMENTS[experiment]
                g = saved[(experiment, "full")]
                observed = (g["offered_request_count"].astype(np.float64) - g["missing_token_request_count"].astype(np.float64)
                            - g["request_count"].astype(np.float64))
                expected = residual.rotate(definition.transform, fixed_sets.get(definition.fixed, set()), offsets, layout) if len(residual) else {}
                shared_ok &= np.array_equal(observed, expected.get("v", np.zeros(layout.minutes)))
            record("offered_and_filtered_share_offsets", draw, shared_ok)
            for cap, base in (("whole_day_cap163840", "whole_day"), ("regime_whole_day_cap163840", "regime_whole_day")):
                if cap in spec.experiments:
                    expected = between_caps.rotate(er.EXPERIMENTS[cap].transform, set(), offsets, layout)
                    record(f"{cap}_matched_offsets", draw, all(
                        np.array_equal(saved[(cap, "full")][c].astype(np.float64) - saved[(base, "full")][c].astype(np.float64),
                                       expected.get(c, np.zeros(layout.minutes))) for c in TOKEN_COLUMNS))
            for held, base, label in (("top10_fixed", "whole_day", "top10"), ("dominant_fixed_whole_day", "whole_day", "dominant"),
                                      ("dominant_fixed_regime_whole_day", "regime_whole_day", "dominant")):
                if held not in spec.experiments:
                    continue
                transform = er.EXPERIMENTS[base].transform
                ok = True
                for row_set, names in zip(fixed_rows[label], (TOKEN_COLUMNS, OFFERED_COLUMNS)):
                    moved = row_set.rotate(transform, set(), offsets, layout)
                    still = row_set.rotate("real", set(), offsets, layout)
                    for name in names:
                        observed = saved[(base, "full")][name].astype(np.float64) - saved[(held, "full")][name].astype(np.float64)
                        ok &= np.array_equal(observed, moved[name] - still[name])
                record(f"{held}_behavior", draw, ok)
        basis = {
            "group_coverage": "runner_verification", "minute_grids_complete": "saved_vectors_vs_reference",
            "independent_p99_max_totals": "independent_statistics",
            "global_conservation_vs_reference_totals": "saved_vectors_vs_reference",
            "offered_columns_null_for_non_offered_experiments": "runner_verification",
            "weekly_totals_preserved": "saved_vectors_vs_reference",
            "transition_day_exact_and_interval_totals": "saved_vectors_vs_reference",
        }
        for name, failed in failures.items():
            report.add(f"all_draws:{name}", not failed, basis.get(name, "saved_vectors_vs_independent_subset_rotation"),
                       {"draws_checked": len(checked), "failed_draws": failed})
    finally:
        if own_connection:
            con.close()
    report.add("algorithmic_properties_not_directly_verified", True, "algorithm_and_synthetic_tests", list(ALGORITHMIC_PROPERTIES))
    return {"window": spec.name, "master_seed": spec.master_seed, "run_dir": str(run_dir), "draws": expected_draws,
            "ok": report.ok, "failed": report.failed(), "n_checks": len(report.checks), "subset_sizes": subset_sizes,
            "checks": report.checks}
