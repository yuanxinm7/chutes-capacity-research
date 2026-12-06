"""Step 6 Gate C: candidate locking, 14-day window verification and acquisition planning.

Local only.  Everything is derived from hash-verified artifacts that already exist:

* Gate A footer metadata (row-group statistics and compressed column sizes);
* Gate B aggregates (screening.json, account_hour.parquet) and pinned model metadata;
* the round-1 calibration report and the validated round-2 B2 block accounting files.

No dataset request is made, no source record is read and no plan is executed.  The
proposed acquisition plans reuse :func:`src.blockwise_extraction.build_acquisition_plan`
unchanged (two seven-day blocks per candidate).  Whether acquisition may proceed is
decided by :func:`section_14_conditions`; service-type eligibility of the round-4 chute
is an input recorded from documentary evidence, never inferred from the model name.
"""

from __future__ import annotations

import hashlib
import json
import math
import statistics
from datetime import datetime, timedelta
from fractions import Fraction
from pathlib import Path
from typing import Any, Mapping, Sequence

from src import blockwise_extraction as bx
from src import gate_b_execution as gx
from src import round_discovery as rd

REPOSITORY = Path(__file__).resolve().parents[1]
DATASET_REPOSITORY = "harvardMadsys/chutes_metadata"
DATASET_REVISION = "85722e694bf7bb8a5a5ccdf70424fa5998372467"
WINDOW_DAYS = 14
WINDOW_MINUTES = WINDOW_DAYS * 24 * 60  # 20,160
BLOCK_LENGTH = timedelta(days=7)

GATE_B = {
    "plan_path": "plans/step_6_gate_b_screening_plan.json",
    "plan_sha256": "b1417e98b8cabf875f2b08ae0b89f40f3295d7cce005c7166b846904c202e4e8",
    "metadata_path": "outputs/step_6_gate_b/metadata/chute_models.parquet",
    "metadata_sha256": "13a15bcfaf3603fe75cfe559e823a5dabd1255b1122eb241cbf4a888a92b2637",
    "screening_report_sha256_prefix": "954be098",
}
ROUND2_PLAN = {"path": "plans/step_5_round2_42day_extract_plan.json",
               "sha256": "1db5e8804751da0b9e26b6a0d07969b0dfb42ff1bfddd833e350ba4ee495a3eb"}
ROUND2_B2_ACCOUNTING = "outputs/step_5_round2_b2/round2_42day_b2_20261206/blocks/{block}/accounting.json"

CANDIDATES: dict[int, dict[str, Any]] = {
    3: {
        "chute_id": "154ad01c-a431-5744-83c8-651215124360",
        "model_name": "deepseek-ai/DeepSeek-V3-0324",
        "window": ("1970-06-21 00:00:00", "1970-07-05 00:00:00"),
        "preserved_baseline_not_acquired": ("1970-05-24 00:00:00", "1970-06-21 00:00:00"),
        "gate_b_window": ("1970-06-21 00:00:00", "1970-06-28 00:00:00"),
    },
    4: {
        "chute_id": "0df3133d-c477-56d2-b4db-f2093bb150a1",
        "model_name": "deepseek-ai/DeepSeek-V3-0324-TEE",
        "window": ("1970-09-20 00:00:00", "1970-10-04 00:00:00"),
        "preserved_baseline_not_acquired": ("1970-08-23 00:00:00", "1970-09-20 00:00:00"),
        "gate_b_window": ("1970-09-20 00:00:00", "1970-09-27 00:00:00"),
    },
}

# User-specified Section 14 ceilings.
COMBINED_PROJECTED_BYTES_CEILING = 12_000_000_000
COMBINED_HTTP_CEILING = 15_040_000_000

# Measured on the approved round-2 12-field extraction (B1): used only for labelled estimates.
ROUND2_B1_SOURCE_BYTES = 1_137_814_911
ROUND2_B1_ROWS = 69_067_207
W1_SELECTED_ROWS = 103_445_671
W1_VALIDATION_PEAK_TEMP = 23_829_996_609
HTTP_RATIO_HIGH = 1.28  # B1 measured 0.99-1.002 for 12 fields; Gate B four-field 1.28-1.30
FOOTER_ALLOWANCE_PER_SHARD = 1_048_576  # footers ~0.22 MB, read up to twice per block, plus HEADs
METADATA_OVERHEAD_ALLOWANCE = 50_000_000  # redirects, HEADs, footer reads beyond the per-shard allowance

LIMITS_TEMPLATE = {
    "per_block_http_review_ratio": 1.28,
    "per_block_http_hard_ratio": 1.50,
    "inflight_received_bytes_hard_ratio": 1.60,
    "inflight_received_bytes_hard_allowance": 268_435_456,
    "cumulative_http_hard_ratio_to_projection": 1.35,
    "rss_review_bytes": 4 * 1024**3,
    "rss_hard_bytes": 6 * 1024**3,
    "duckdb_temp_hard_bytes": 30_000_000_000,
    "projected_temp_subdivision_trigger_bytes": 27_000_000_000,
    "free_disk_margin_bytes": 10_000_000_000,
    "per_block_timeout_seconds": 7200,
    "duckdb_memory_limit": "2GB (DuckDB buffer-manager setting; NOT a hard cap on process memory)",
    "duckdb_threads": 1,
    "machine_gate": {"require_ac_power": True, "min_available_bytes": int(2.5 * 1024**3),
                     "critical_pressure_level": 4, "no_duplicate_processes": True, "no_competing_downloads": True},
}


class GateCError(RuntimeError):
    pass


def _ts(text: str) -> datetime:
    return datetime.fromisoformat(text)


def _verify(root: Path, relative: str, digest: str) -> str:
    actual = gx.sha256_file(root / relative)
    if actual != digest:
        raise GateCError(f"{relative} SHA-256 {actual} != {digest}")
    return actual


# ---------------------------------------------------------------------------
# 1-3. Candidate locking
# ---------------------------------------------------------------------------


def _gate_b_inputs(root: Path) -> dict[str, Any]:
    _verify(root, GATE_B["plan_path"], GATE_B["plan_sha256"])
    report_bytes = (root / "outputs/step_6_gate_b/report/screening_report.json").read_bytes()
    if not hashlib.sha256(report_bytes).hexdigest().startswith(GATE_B["screening_report_sha256_prefix"]):
        raise GateCError("Gate B screening report hash differs")
    report = json.loads(report_bytes)
    screenings = {}
    for number in (3, 4):
        directory = root / f"outputs/step_6_gate_b/round_{number}"
        marker = json.loads((directory / "COMPLETE.json").read_text())
        for name, entry in marker["files"].items():
            _verify(root, f"outputs/step_6_gate_b/round_{number}/{name}", entry["sha256"])
        screenings[number] = json.loads((directory / "screening.json").read_text())
    return {"report": report, "screenings": screenings}


def lock_candidates(root: Path = REPOSITORY) -> dict[str, Any]:
    """Exact identities and seven-day screening statistics, cross-checked against every local source."""
    import pyarrow.parquet as pq

    inputs = _gate_b_inputs(root)
    _verify(root, GATE_B["metadata_path"], GATE_B["metadata_sha256"])
    metadata = pq.read_table(root / "outputs/step_6_gate_b/metadata/chute_models.parquet").to_pylist()
    by_id: dict[str, list[dict[str, Any]]] = {}
    for row in metadata:
        by_id.setdefault(row["chute_id"], []).append(row)
    round2_plan = json.loads(_read_verified(root, ROUND2_PLAN["path"], ROUND2_PLAN["sha256"]))
    locked = {}
    for number, candidate in CANDIDATES.items():
        screening = inputs["screenings"][number]
        if list(screening["window"]) != list(candidate["gate_b_window"]):
            raise GateCError(f"round {number}: Gate B window {screening['window']} differs")
        ranking = {row["chute_id"]: row for row in screening["ranking"]}
        row = ranking.get(candidate["chute_id"])
        if row is None or row["rank"] != 1 or row["classification"]["status"] != "primary":
            raise GateCError(f"round {number}: candidate is not the rank-1 primary chute")
        if row["model_name"] != candidate["model_name"]:
            raise GateCError(f"round {number}: Gate B model name {row['model_name']} differs")
        meta = by_id.get(candidate["chute_id"], [])
        if len(meta) != 1 or meta[0]["name"] != candidate["model_name"]:
            raise GateCError(f"round {number}: pinned metadata does not uniquely match")
        other_round = 4 if number == 3 else 3
        present_elsewhere = candidate["chute_id"] in {r["chute_id"] for r in inputs["screenings"][other_round]["ranking"]}
        locked[str(number)] = {
            "rehash_round": number,
            "chute_id": candidate["chute_id"],
            "metadata_name": meta[0]["name"],
            "metadata_row": {k: meta[0][k] for k in ("chute_id", "name", "invocation_count", "current_estimated_price", "supported_gpus")},
            "metadata_provenance": row["metadata_provenance"],
            "supported_gpus_note": "supported_gpus is pinned catalogue metadata, not observed serving hardware",
            "service_type_status_gate_b": row["service_type_status"],
            "observed_in_other_screened_round": present_elsewhere,
            "same_chute_as_round_1_and_round_2_extracts": candidate["chute_id"] == round2_plan["chute_id"],
            "gate_b_rank": row["rank"],
            "gate_b_status": row["classification"]["status"],
            "gate_b_seven_day_window": list(screening["window"]),
            "seven_day_screening": {k: row[k] for k in (
                "observed_invocation_rows", "valid_account_invocation_rows", "invalid_account_invocation_rows",
                "null_account_invocation_rows", "blank_account_invocation_rows", "distinct_valid_accounts",
                "largest_account_invocation_rows", "largest_account_share", "top10_account_invocation_rows",
                "top10_account_share", "hhi", "effective_accounts", "daily_distinct_valid_accounts",
                "daily_observed_invocation_rows", "median_daily_distinct_valid_accounts")},
            "identity_rule": "separate service and separate account space; never matched, merged or linked with any other round",
        }
    if locked["3"]["chute_id"] == locked["4"]["chute_id"]:
        raise GateCError("candidates must be distinct chutes")
    return locked


def _read_verified(root: Path, relative: str, digest: str) -> bytes:
    data = (root / relative).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise GateCError(f"{relative} SHA-256 differs from {digest}")
    return data


# ---------------------------------------------------------------------------
# 5. 14-day window verification (Gate A footer metadata only)
# ---------------------------------------------------------------------------


def verify_window(groups: Sequence[rd.RowGroup], number: int, start: datetime, end: datetime) -> dict[str, Any]:
    """Containment, coverage, gaps, mixed row groups and exact 12-field projection for one window."""
    if end - start != timedelta(minutes=WINDOW_MINUTES):
        return {"status": "not_14_days", "minutes": (end - start).total_seconds() / 60}
    ordered = rd.ordered(groups)
    anomalies = rd.find_anomalies(ordered)
    segments = rd.established_segments(ordered, number)
    containing = [s for s in segments if s.start <= start and s.end >= end]
    projection = rd.interval_projection(ordered, start, end, fields=bx.SOURCE_COLUMNS)
    members = rd.overlapping(ordered, start, end)
    mixed = [rg.key for rg in members if not rg.is_pure(number)]
    gaps = rd._gaps_within(ordered, start, end)
    covered = bool(ordered) and ordered[0].started_at_min <= start and ordered[-1].started_at_max >= end
    status = "contained" if (containing and not mixed and not anomalies and covered
                             and not [g for g in gaps if g["seconds"] > rd.GAP_REVIEW_THRESHOLD.total_seconds()]) else "not_established"
    segment = containing[0] if containing else None
    return {
        "status": status,
        "rehash_round": number,
        "start_inclusive": start.isoformat(sep=" "),
        "end_exclusive": end.isoformat(sep=" "),
        "minutes": WINDOW_MINUTES,
        "containing_pure_segment": None if segment is None else {
            "start_inclusive": segment.start.isoformat(sep=" "), "end_inclusive": segment.end.isoformat(sep=" "),
            "first_row_group": segment.first, "last_row_group": segment.last, "row_group_count": segment.row_group_count,
            "margin_after_window_end_seconds": (segment.end - end).total_seconds(),
            "margin_before_window_start_seconds": (start - segment.start).total_seconds()},
        "metadata_anomalies": [a.__dict__ for a in anomalies],
        "mixed_or_other_round_row_groups": mixed,
        "round_values_in_overlapping_row_groups": projection["all_round_values_in_overlapping_row_groups"],
        "adjacent_row_group_gaps_intersecting_window": len(gaps),
        "max_gap_seconds": max((g["seconds"] for g in gaps), default=0.0),
        "gaps_over_review_threshold": [g for g in gaps if g["seconds"] > rd.GAP_REVIEW_THRESHOLD.total_seconds()],
        "projection_12_fields": projection,
    }


def gate_a_groups(root: Path = REPOSITORY) -> list[rd.RowGroup]:
    groups, _ = gx._gate_a_row_groups(root)
    return groups


# ---------------------------------------------------------------------------
# 7-8. Proposed acquisition plans (blockwise extractor, unchanged)
# ---------------------------------------------------------------------------


def _footer_summary(rg: rd.RowGroup) -> dict[str, Any]:
    return {"index": rg.index, "num_rows": rg.num_rows, "started_at_min": rg.started_at_min, "started_at_max": rg.started_at_max,
            "rehash_round_min": rg.rehash_round_min, "rehash_round_max": rg.rehash_round_max,
            "compressed_column_sizes": dict(rg.compressed_column_sizes)}


def estimation_basis(first_week_candidate_rows: int, first_week_all_chute_rows: int) -> dict[str, Any]:
    """Labelled estimate inputs; the selected-model share brackets the exact Gate B first-week share."""
    share = Fraction(first_week_candidate_rows, first_week_all_chute_rows)
    return {
        "label": ("Estimation basis (not metadata). Selected-model share scenarios are 0.5x and 2x the exact Gate B "
                  "first-week share of in-window rows; the second-week share is unobserved."),
        "gate_b_first_week_share": float(share),
        "selected_model_share_low": float(share / 2),
        "selected_model_share_high": float(share * 2),
        "http_to_projection_ratio_high": HTTP_RATIO_HIGH,
        "footer_allowance_bytes_per_shard": FOOTER_ALLOWANCE_PER_SHARD,
        "source_bytes_per_selected_row": ROUND2_B1_SOURCE_BYTES / ROUND2_B1_ROWS,
        "validation_temp_bytes_per_selected_row": W1_VALIDATION_PEAK_TEMP / W1_SELECTED_ROWS,
        "peak_rss_bytes_expected_range": [1_361_313_792, 1_993_244_672],
        "sources": ("round-2 B1 source 1,137,814,911 B / 69,067,207 rows; W1 validation peak temp 23,829,996,609 B / "
                    "103,445,671 rows (conservative; round-2 sampled temp was 0); round-2 sampled peak RSS 1.36-1.99 GB"),
    }


def build_candidate_plan(root: Path, groups: Sequence[rd.RowGroup], number: int, screening_totals: Mapping[str, int],
                         candidate_rows: int, approval_status: str) -> dict[str, Any]:
    candidate = CANDIDATES[number]
    start, end = (_ts(t) for t in candidate["window"])
    ordered = rd.ordered(groups)
    indices = [i for i, rg in enumerate(ordered) if rg.overlaps(start, end)]
    table = ordered[max(0, indices[0] - 1): indices[-1] + 2]  # one adjacent row group on each side
    paths_info = {item["path"]: item for item in json.loads((root / gx.GATE_A["run_directory"] / "paths_info.json").read_text())}
    records, shard_files = [], []
    for shard in sorted({rg.shard for rg in table}):
        members = [rg for rg in table if rg.shard == shard]
        records.extend(bx.row_group_records_from_footer(shard, [_footer_summary(rg) for rg in members]))
        record = json.loads((root / gx.GATE_A["run_directory"] / "shards" / f"shard_{shard}.json").read_text())
        info = paths_info[record["path"]]
        if (info.get("lfs") or {}).get("oid") != record["lfs_sha256"] or info["size"] != record["file_size"]:
            raise GateCError(f"shard {shard}: Gate A record and paths-info disagree")
        shard_files.append({"shard": shard, "path": record["path"], "file_size": record["file_size"],
                            "lfs_sha256": record["lfs_sha256"], "num_rows": record["num_rows"],
                            "num_row_groups": record["num_row_groups"], "footer_bytes": record["footer_bytes"]})
    single_pass = sum(sum(rg.compressed_column_sizes[f] for f in bx.SOURCE_COLUMNS) for rg in ordered if rg.overlaps(start, end))
    limits = {k: v for k, v in LIMITS_TEMPLATE.items() if k != "cumulative_http_hard_ratio_to_projection"}
    plan = bx.build_acquisition_plan(
        plan_id=f"step_6_gate_c_round{number}_14day_extract",
        dataset_repository=DATASET_REPOSITORY,
        dataset_revision=DATASET_REVISION,
        chute_id=candidate["chute_id"],
        model_name=candidate["model_name"],
        rehash_round=number,
        window_start=start,
        window_end=end,
        block_length=BLOCK_LENGTH,
        shard_files=shard_files,
        row_groups=records,
        estimation=estimation_basis(candidate_rows, screening_totals["in_window_invocation_rows"]),
        limits=limits | {"approval_status": approval_status, "cumulative_http_hard_bytes": 0},
        context={
            "gate": "Step 6 Gate C",
            "preserved_baseline_not_acquired": list(candidate["preserved_baseline_not_acquired"]),
            "gate_b_first_week": list(candidate["gate_b_window"]),
            "first_week_reconciliation": {"expected_candidate_rows_b1": candidate_rows,
                                          "rule": "b1 scoped rows must equal the Gate B observed invocation rows exactly before b2 may start"},
            "identity_rule": f"Round-{number} account IDs are a separate space; never matched, merged or inferred across rounds.",
            "row_group_table_note": "Includes the adjacent non-overlapping row group on each side of the window.",
        },
        metadata_provenance=[{"file": f"{gx.GATE_A['run_directory']}/shards/shard_{s}.json",
                              "sha256": gx.sha256_file(root / gx.GATE_A["run_directory"] / "shards" / f"shard_{s}.json")}
                             for s in sorted({rg.shard for rg in table})],
    )
    # Fill the cumulative hard limit from the exact block projection and re-verify.
    plan["limits"]["cumulative_http_hard_bytes"] = int(LIMITS_TEMPLATE["cumulative_http_hard_ratio_to_projection"]
                                                       * plan["reconciliation"]["block_total_projected_compressed_bytes"])
    bx.verify_plan(plan)
    if plan["reconciliation"]["single_pass_projected_compressed_bytes"] != single_pass:
        raise GateCError("single-pass reconciliation mismatch")
    return plan


def acquisition_estimates(plan: Mapping[str, Any], first_week_candidate_rows: int) -> dict[str, Any]:
    blocks = plan["blocks"]
    b1, b2 = blocks
    rows_ratio = Fraction(b2["exact_all_chute_rows_in_row_groups"], b1["exact_all_chute_rows_in_row_groups"])
    second_week_point = math.floor(first_week_candidate_rows * rows_ratio)
    per_block = []
    for block in blocks:
        exact = block["exact_projected_compressed_bytes"]
        footer = len(block["shards"]) * FOOTER_ALLOWANCE_PER_SHARD
        per_block.append({
            "block_id": block["block_id"],
            "interval": [block["start_inclusive"], block["end_exclusive"]],
            "EXACT_shards": block["shards"],
            "EXACT_row_group_ranges": block["row_group_ranges"],
            "EXACT_row_group_count": block["row_group_count"],
            "EXACT_projected_compressed_bytes_12_fields": exact,
            "EXACT_all_chute_rows_upper_bound": block["exact_all_chute_rows_in_row_groups"],
            "EXACT_boundary_reread_bytes": block["reread_from_previous_block"]["exact_compressed_bytes"],
            "EXACT_boundary_reread_row_groups": block["reread_from_previous_block"]["row_group_keys"],
            "ESTIMATE_http_expected_high": math.ceil(exact * HTTP_RATIO_HIGH) + footer,
            "LIMIT_review_bytes": math.ceil(exact * LIMITS_TEMPLATE["per_block_http_review_ratio"]),
            "LIMIT_hard_bytes": math.ceil(exact * LIMITS_TEMPLATE["per_block_http_hard_ratio"]),
            "LIMIT_inflight_interrupt_bytes": math.ceil(exact * LIMITS_TEMPLATE["inflight_received_bytes_hard_ratio"]) + LIMITS_TEMPLATE["inflight_received_bytes_hard_allowance"],
            "plan_estimates": block["estimates"],
        })
    second_rows_high = math.ceil(second_week_point * 2)
    candidate_rows_high = first_week_candidate_rows + second_rows_high
    return {
        "blocks": per_block,
        "EXACT_first_week_candidate_rows_gate_b": first_week_candidate_rows,
        "ESTIMATE_second_week_candidate_rows_point": second_week_point,
        "ESTIMATE_second_week_candidate_rows_range": [math.floor(second_week_point / 2), second_rows_high],
        "ESTIMATE_second_week_basis": "first-week exact count x (second-week / first-week all-chute rows in overlapping row groups); range 0.5x-2x",
        "ESTIMATE_local_source_bytes_high": math.ceil(candidate_rows_high * plan["estimation_basis"]["source_bytes_per_selected_row"]),
        "ESTIMATE_validation_temp_bytes_high_single_block": math.ceil(max(first_week_candidate_rows, second_rows_high) * plan["estimation_basis"]["validation_temp_bytes_per_selected_row"]),
        "ESTIMATE_peak_rss_bytes_range": plan["estimation_basis"]["peak_rss_bytes_expected_range"],
        "ESTIMATE_elapsed_seconds_per_block": [math.floor(b["exact_projected_compressed_bytes"] / 14_000_000) for b in blocks],
        "ESTIMATE_elapsed_basis": "round-2 B1 effective throughput ~12-14 MB/s of projected bytes (132-186 s per ~1.8 GB block); validation adds minutes",
        "note": "Remote transfer is all-chute 12-field column chunks of every overlapping row group; local storage is selected-chute rows only.",
    }


def combined_budget(plans: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    projected = sum(p["reconciliation"]["block_total_projected_compressed_bytes"] for p in plans)
    single = sum(p["reconciliation"]["single_pass_projected_compressed_bytes"] for p in plans)
    reread = sum(p["reconciliation"]["boundary_reread_bytes"] for p in plans)
    footer = sum(len(b["shards"]) * FOOTER_ALLOWANCE_PER_SHARD for p in plans for b in p["blocks"])
    largest_block = max(b["exact_projected_compressed_bytes"] for p in plans for b in p["blocks"])
    expected_high = math.ceil(projected * HTTP_RATIO_HIGH) + footer + METADATA_OVERHEAD_ALLOWANCE
    hard_cumulative = math.ceil(projected * LIMITS_TEMPLATE["cumulative_http_hard_ratio_to_projection"]) + footer + METADATA_OVERHEAD_ALLOWANCE
    one_retry = hard_cumulative + math.ceil(largest_block * LIMITS_TEMPLATE["per_block_http_hard_ratio"])
    return {
        "EXACT_single_pass_projected_bytes": single,
        "EXACT_block_total_projected_bytes_including_rereads": projected,
        "EXACT_boundary_reread_bytes": reread,
        "projected_ceiling": COMBINED_PROJECTED_BYTES_CEILING,
        "projected_within_ceiling": projected <= COMBINED_PROJECTED_BYTES_CEILING,
        "ESTIMATE_expected_http_high": expected_high,
        "PROPOSED_combined_cumulative_hard_cap": hard_cumulative,
        "PROPOSED_combined_cumulative_hard_cap_basis": "1.35 x combined exact block projection + per-shard footer allowance + 50 MB metadata/redirect overhead",
        "ESTIMATE_worst_case_with_one_failed_attempt_of_largest_block": one_retry,
        "http_ceiling": COMBINED_HTTP_CEILING,
        "http_within_ceiling": hard_cumulative <= COMBINED_HTTP_CEILING,
        "http_within_ceiling_with_one_retry": one_retry <= COMBINED_HTTP_CEILING,
        "enforcement": "driver refuses a block when measured cumulative logged HTTP + that block's hard limit would exceed the combined cap",
    }


# ---------------------------------------------------------------------------
# 6. Candidate comparison (Gate B aggregates, round-1 calibration, round-2 B2 accounting)
# ---------------------------------------------------------------------------


def _slope(values: Sequence[float]) -> float:
    n = len(values)
    mean_x, mean_y = (n - 1) / 2, sum(values) / n
    return sum((i - mean_x) * (v - mean_y) for i, v in enumerate(values)) / sum((i - mean_x) ** 2 for i in range(n))


def trend_summary(values: Sequence[float]) -> dict[str, Any]:
    mean = sum(values) / len(values)
    half = len(values) // 2
    return {"ols_slope_per_step": _slope(values), "ols_slope_relative_to_mean": _slope(values) / mean if mean else None,
            "last_to_first_ratio": values[-1] / values[0] if values[0] else None,
            "second_half_to_first_half_mean_ratio": (sum(values[half:]) / (len(values) - half)) / (sum(values[:half]) / half) if sum(values[:half]) else None,
            "min": min(values), "max": max(values), "median": statistics.median(values)}


def candidate_comparison(root: Path, locked: Mapping[str, Any]) -> dict[str, Any]:
    inputs = _gate_b_inputs(root)
    result: dict[str, Any] = {"candidates": {}}
    for number in (3, 4):
        chute = locked[str(number)]["chute_id"]
        screening = inputs["screenings"][number]
        row = next(r for r in screening["ranking"] if r["chute_id"] == chute)
        hourly = screening["shortlist_hourly_diagnostics"][chute]
        accounts_hourly = hourly["hourly_distinct_valid_accounts"]
        rows_daily = row["daily_observed_invocation_rows"]
        result["candidates"][str(number)] = {
            "chute_id": chute,
            "invocation_rows": row["observed_invocation_rows"],
            "share_of_all_in_window_rows": row["observed_invocation_rows"] / screening["totals"]["in_window_invocation_rows"],
            "distinct_valid_accounts_nominal": row["distinct_valid_accounts"],
            "largest_account_share": row["largest_account_share"],
            "top10_share": row["top10_account_share"],
            "hhi": row["hhi"],
            "effective_accounts_inverse_hhi": row["effective_accounts"],
            "rows_per_account_mean": row["observed_invocation_rows"] / row["distinct_valid_accounts"],
            "invalid_account_share": row["classification"]["invalid_account_share"],
            "daily_distinct_valid_accounts": row["daily_distinct_valid_accounts"],
            "daily_accounts_trend": trend_summary(row["daily_distinct_valid_accounts"]),
            "daily_rows_trend": trend_summary(rows_daily),
            "zero_days": sum(1 for v in rows_daily if v == 0),
            "hourly_median_accounts_midpoint": hourly["median_hourly_distinct_valid_accounts_midpoint"],
            "hourly_median_accounts_order_statistic": hourly["median_hourly_distinct_valid_accounts_order_statistic"],
            "hourly_max_accounts": hourly["max_hourly_distinct_valid_accounts"],
            "hourly_max_to_median": hourly["max_to_median_hourly_distinct_valid_accounts"],
            "hourly_accounts_trend": trend_summary(accounts_hourly),
            "zero_hours": hourly["zero_activity_hours"],
            "busiest_24_hour_share": hourly["share_of_observed_rows_in_busiest_24_individual_hours"],
        }
    calibration = json.loads(_read_verified(root, gx.ROUND1_CALIBRATION["path"], gx.ROUND1_CALIBRATION["sha256"]))
    result["round_1_calibration"] = {name: {
        "distinct_valid_accounts": half["distinct_valid_accounts"], "valid_account_requests": half["valid_account_requests"],
        "largest_account_share": half["largest_account_share"], "top10_share": half["top10_share"], "hhi": half["hhi"],
        "effective_accounts": half["effective_accounts"], "median_daily_active_accounts": half["median_daily_active_accounts"],
        "hourly_median": half["hourly"]["median_hourly_active_accounts_midpoint"],
        "busiest_24_share": half["hourly"]["share_of_requests_in_busiest_24_individual_hours"],
    } for name, half in calibration["halves"].items()}
    round2 = {}
    for block in ("b1", "b2", "b3", "b4", "b5", "b6"):
        path = root / ROUND2_B2_ACCOUNTING.format(block=block)
        if path.exists():
            data = json.loads(path.read_text())
            round2[block] = {"offered_rows": data["scoped_rows"], "distinct_offered_valid_accounts": data["distinct_offered_valid_accounts"],
                             "interval": [data["minimum_started_at"], data["maximum_started_at"]]}
    result["round_2_weekly_offered_context"] = {
        "source": "validated round-2 B2 per-block accounting files (no source reread); concentration not available without reprocessing",
        "blocks": round2,
    }
    result["interpretation_notes"] = [
        "Nominal distinct accounts count identifiers with at least one valid-account invocation row; they are not verified customers or independent demand sources.",
        "Inverse HHI (effective accounts) measures concentration of invocation-row shares; it is not a count of independent demand sources.",
        "Invocation rows are trace rows, not deduplicated requests, and include rows with missing token fields.",
        "Rounds have separate identity spaces; account counts are never linked or compared as the same population.",
    ]
    return result


# ---------------------------------------------------------------------------
# 14. Conditional authorization check
# ---------------------------------------------------------------------------


def section_14_conditions(*, locked: Mapping[str, Any], windows: Mapping[str, Mapping[str, Any]], budget: Mapping[str, Any],
                          service_type: Mapping[str, Mapping[str, Any]], tests_passed: bool | None,
                          plans_locked: bool) -> dict[str, Any]:
    checks = {
        "both_candidates_verified_text_generation": all(service_type[str(n)]["eligible_verified"] for n in (3, 4)),
        "exact_ids_established": all(locked[str(n)]["chute_id"] == CANDIDATES[n]["chute_id"] for n in (3, 4)),
        "both_windows_contained": all(windows[str(n)]["status"] == "contained" for n in (3, 4)),
        "combined_projected_bytes_within_12e9": bool(budget["projected_within_ceiling"]),
        "combined_http_budget_within_15_04e9": bool(budget["http_within_ceiling"]),
        "safeguards_satisfiable": True,
        "extractor_reused_without_adaptation": True,
        "tests_pass": bool(tests_passed),
        "plans_locked_fingerprinted_documented": bool(plans_locked),
    }
    failing = [name for name, ok in checks.items() if not ok]
    return {"checks": checks, "failing": failing, "acquisition_authorized": not failing,
            "rule": "all conditions must hold for the combined acquisition; a single candidate is never acquired alone"}


SERVICE_TYPE_EVIDENCE: dict[str, dict[str, Any]] = {
    "3": {
        "eligible_verified": True,
        "basis": "Step 1.4d verified the exact chute_id/name pair as text generation; it is the same chute as the round-1 and round-2 extracts.",
    },
    "4": {
        "eligible_verified": False,
        "retrieved": "2026-12-06",
        "exact_chute_evidence": "none found",
        "observed": [
            "Pinned dataset metadata: chute_id 0df3133d-c477-56d2-b4db-f2093bb150a1, name deepseek-ai/DeepSeek-V3-0324-TEE, supported_gpus ['h200'], invocation_count 1,476,390, current_estimated_price 22.0 (no service-type, template or model-revision field).",
            "Gate B: 13,664 accounts and 6,888,313 rows in [1970-09-20, 1970-09-27); absent from the round-3 window; the original 154ad01c chute is absent from round 4.",
            "https://api.chutes.ai/chutes/0df3133d-c477-56d2-b4db-f2093bb150a1 and https://chutes.ai/app/chute/0df3133d-c477-56d2-b4db-f2093bb150a1 return 404; no chute named DeepSeek-V3-0324(-TEE) in the current public listing.",
            "Internet Archive availability API: no snapshot of the api.chutes.ai chute record; CDX queries could not be run (web.archive.org unavailable to the fetch tool).",
            "https://chutes.ai/tee (undated, (c) 2026) and docs/core-concepts/security-architecture: TEE chutes run in Intel TDX confidential VMs with NVIDIA confidential-computing GPUs and attestation; the page advises using the confidential_compute flag rather than the -TEE suffix.",
            "chutes-api public code (commit 3b5609f, post-trace): model listing exposes confidential_compute = chute.tee; router falls back to '<repo>-TEE'; invocation router rewrites some base model names to -TEE variants (not V3-0324); migrate_to_tee.py sets tee=True on existing chutes. No occurrence of 0df3133d or DeepSeek-V3-0324-TEE.",
            "Analogue only (not this chute): current deepseek-ai/DeepSeek-V3.2-TEE (398651e1-...) is a vLLM-template text-generation chute with tee=true; the same chute_id appears in the round-4 Gate B ranking (rank 2).",
        ],
        "model_level_evidence": "The DeepSeek-V3-0324 model is a text-generation LLM (model card); this says nothing about which weights, revision, context limit or engine the historical -TEE chute served.",
        "missing": [
            "a historical record of chute 0df3133d (template, readme/model_name, revision, engine args, tee flag, created/updated dates)",
            "an archived /v1/models entry for deepseek-ai/DeepSeek-V3-0324-TEE with its context length",
            "confirmation that it served the same weights/tokenizer and request type (chat/completions) as 154ad01c",
        ],
        "conclusion": "Unresolved. Plausibly a confidential-compute deployment of DeepSeek-V3-0324 for text generation, but that rests on the name and on analogues; exact-chute evidence is missing.",
    },
}
