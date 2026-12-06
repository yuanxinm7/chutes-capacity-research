"""Metadata-only helpers for inspecting dataset repositories."""

from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
from pathlib import Path
import random
import struct
from typing import Any, Callable, Mapping, Protocol, Sequence
from urllib.request import Request, urlopen

import pyarrow as pa
import pyarrow.parquet as pq


class DatasetRepositoryClient(Protocol):
    """The small portion of the Hugging Face API this module needs."""

    def list_repo_files(self, *, repo_id: str, repo_type: str) -> list[str]:
        """Return paths stored in a repository without downloading their contents."""


def list_dataset_files(dataset_id: str, api: DatasetRepositoryClient) -> list[str]:
    """Return a sorted list of filenames from a Hugging Face dataset repository.

    This function requests repository metadata only. It does not download, open, or
    inspect the contents of any dataset file.
    """
    if not dataset_id:
        raise ValueError("dataset_id must not be empty")

    filenames = api.list_repo_files(repo_id=dataset_id, repo_type="dataset")
    return sorted(filenames)


class RemoteParquetMetadataError(ValueError):
    """Raised when a remote response cannot safely be treated as Parquet metadata."""


@dataclass(frozen=True)
class RemoteParquetMetadata:
    """Parsed Parquet metadata and the response-body bytes used to obtain it."""

    metadata: pq.FileMetaData
    footer_bytes: int
    bytes_transferred: int


@dataclass(frozen=True)
class RowGroupSummary:
    """Metadata available for one Parquet row group."""

    index: int
    num_rows: int
    started_at_min: datetime | None
    started_at_max: datetime | None
    rehash_round_min: int | None
    rehash_round_max: int | None
    null_counts: dict[str, int | None]
    compressed_column_sizes: dict[str, int]


@dataclass(frozen=True)
class TimestampGap:
    """A positive interval between adjacent row-group timestamp statistics."""

    before_group: int
    after_group: int
    duration: timedelta


@dataclass(frozen=True)
class ShardRowGroupMap:
    """Row-group summaries and diagnostics derived from Parquet footer metadata."""

    row_groups: tuple[RowGroupSummary, ...]
    timestamp_minima_are_ordered: bool | None
    overlapping_timestamp_pairs: tuple[tuple[int, int], ...]
    apparent_timestamp_gaps: tuple[TimestampGap, ...]
    pairs_missing_timestamp_statistics: tuple[tuple[int, int], ...]


@dataclass(frozen=True)
class ModelRankingRow:
    """Exact account-based ranking metrics for one valid Chutes model ID."""

    chute_id: str
    distinct_active_accounts: int
    total_requests: int
    valid_account_requests: int
    invalid_account_requests: int
    largest_single_account_valid_requests: int
    largest_single_account_share: float
    model_name: str | None
    supported_gpus: str | None
    metadata_status: str


@dataclass(frozen=True)
class RankingDataQuality:
    """Reconciled counts for all records inside the requested scope."""

    total_requests: int
    valid_chute_requests: int
    valid_account_requests: int
    invalid_account_requests: int
    null_chute_id_requests: int
    blank_chute_id_requests: int

    @property
    def reconciles(self) -> bool:
        """Whether reported inclusion and exclusion categories equal the total."""
        return self.total_requests == (
            self.valid_account_requests
            + self.invalid_account_requests
            + self.null_chute_id_requests
            + self.blank_chute_id_requests
        )


@dataclass(frozen=True)
class DuplicateMetadataKey:
    """A non-unique model metadata key that is intentionally not joined."""

    chute_id: str
    row_count: int


@dataclass(frozen=True)
class ModelRankingResult:
    """Full model ranking plus model-metadata integrity and quality checks."""

    rows: tuple[ModelRankingRow, ...]
    data_quality: RankingDataQuality
    duplicate_metadata_keys: tuple[DuplicateMetadataKey, ...]
    null_metadata_key_rows: int


@dataclass(frozen=True)
class TokenValueAudit:
    """Quality counts and one descriptive extreme for a recorded token field.

    The anomaly counts are independent: a finite negative fractional value, for
    example, is counted as both negative and non-integer. ``valid_values`` is
    the non-null, finite, non-negative, integer-valued subset.
    """

    null_values: int
    non_null_values: int
    valid_values: int
    negative_values: int
    non_finite_values: int
    non_integer_values: int
    zero_values: int
    maximum_finite_value: float | None
    maximum_finite_user_id: str | None
    maximum_finite_minute: datetime | None


@dataclass(frozen=True)
class TokenConservation:
    """Comparison of one field before and after valid-account aggregation."""

    source_all_requests_sum: float | None
    source_valid_account_sum: float | None
    aggregate_sum: float | None
    excluded_invalid_account_sum: float | None
    meaningful: bool
    difference: float | None
    tolerance: float | None


@dataclass(frozen=True)
class RequestSizePercentiles:
    """Approximate percentiles of valid individual request token measurements."""

    p50: float | None
    p99: float | None
    p999: float | None
    method: str


@dataclass(frozen=True)
class AccountMinuteDataQuality:
    """Request/account reconciliation for a selected model and time interval."""

    total_requests: int
    valid_account_requests: int
    invalid_account_requests: int
    distinct_valid_accounts: int
    account_minute_rows: int

    @property
    def reconciles(self) -> bool:
        return self.total_requests == self.valid_account_requests + self.invalid_account_requests


@dataclass(frozen=True)
class AccountMinuteAggregationResult:
    """Audit and reconciliation results for a sparse account-minute artifact."""

    output_path: Path
    data_quality: AccountMinuteDataQuality
    token_audits: dict[str, TokenValueAudit]
    token_conservation: dict[str, TokenConservation]
    request_size_percentiles: dict[str, RequestSizePercentiles]


@dataclass(frozen=True)
class FilteredTokenScenarioResult:
    """One request-level token-filtering derivative and its audit metrics.

    ``metrics`` intentionally contains JSON-serializable primitive values.  The
    derivative is a separate, provenance-bound view of the immutable source;
    it never replaces the unfiltered source or its original aggregation.
    """

    scenario_id: str
    input_token_cap: int | None
    output_path: Path
    metrics: dict[str, Any]


@dataclass(frozen=True)
class FilteredTokenScenariosResult:
    """Results of locally deriving several request-level token scenarios."""

    offered_demand_path: Path
    source_metrics: dict[str, Any]
    scenarios: tuple[FilteredTokenScenarioResult, ...]


@dataclass(frozen=True)
class AccountMinuteDerivativeSummary:
    """Identity and global totals for a sparse account-minute derivative."""

    distinct_accounts: int
    account_minute_rows: int
    request_count: int
    input_tokens: float
    output_tokens: float


@dataclass(frozen=True)
class AccountRotationOffsets:
    """All coupled offsets for one account in one Monte Carlo draw.

    Whole-day and minute-level rotations intentionally share the whole-day
    component.  The independent ``within_day_offset_minutes`` makes their sum
    uniform over the complete observation window.
    """

    user_id: str
    whole_day_offset_minutes: int
    within_day_offset_minutes: int
    first_half_offset_minutes: int
    second_half_offset_minutes: int


@dataclass(frozen=True)
class MinuteDemandVector:
    """A dense aggregate-minute vector, including zero-workload minutes."""

    minute_starts: tuple[datetime, ...]
    request_counts: tuple[int, ...]
    input_tokens: tuple[float, ...]
    output_tokens: tuple[float, ...]


@dataclass(frozen=True)
class RandomizationDraw:
    """One aggregate vector produced by a reproducible account re-timing draw."""

    experiment: str
    draw_index: int
    period: str
    vector: MinuteDemandVector
    metrics: dict[str, float | int]


@dataclass(frozen=True)
class AccountRotationRun:
    """Draw-level vectors and provenance for approved circular rotations only."""

    derivative_summary: AccountMinuteDerivativeSummary
    top_input_accounts: tuple[str, ...]
    account_order: tuple[str, ...]
    draws: tuple[RandomizationDraw, ...]
    rng_name: str
    master_seed: int
    day_minutes: int
    days: int


UrlOpen = Callable[[Request], object]


def read_remote_parquet_metadata(
    file_url: str,
    file_size: int,
    *,
    max_footer_bytes: int = 1_048_576,
    urlopen_fn: UrlOpen = urlopen,
) -> RemoteParquetMetadata:
    """Read a remote Parquet footer through validated HTTP range requests.

    The function first retrieves the eight-byte Parquet trailer, then retrieves
    exactly the indicated footer. It validates each HTTP response before reading
    its body, so a server that ignores the Range header cannot trigger a full-file
    download. ``bytes_transferred`` counts response-body bytes only.
    """
    if file_size < 8:
        raise RemoteParquetMetadataError("file_size must be at least 8 bytes")
    if max_footer_bytes < 8:
        raise ValueError("max_footer_bytes must be at least 8 bytes")

    def read_range(start: int, end: int) -> bytes:
        expected_length = end - start + 1
        request = Request(
            file_url,
            headers={"Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"},
        )
        response = urlopen_fn(request)
        try:
            status = getattr(response, "status", response.getcode())
            content_range = response.headers.get("Content-Range")
            expected_range = f"bytes {start}-{end}/{file_size}"
            if status != 206 or content_range != expected_range:
                raise RemoteParquetMetadataError(
                    "server did not return the requested byte range "
                    f"(status={status}, Content-Range={content_range!r})"
                )

            content_length = response.headers.get("Content-Length")
            if content_length is not None and content_length != str(expected_length):
                raise RemoteParquetMetadataError(
                    "Content-Length does not match the requested byte range"
                )

            chunks: list[bytes] = []
            remaining = expected_length
            while remaining:
                chunk = response.read(min(65_536, remaining))
                if not chunk:
                    raise RemoteParquetMetadataError("range response ended early")
                chunks.append(chunk)
                remaining -= len(chunk)

            if response.read(1):
                raise RemoteParquetMetadataError("range response contained extra bytes")
            return b"".join(chunks)
        finally:
            response.close()

    trailer = read_range(file_size - 8, file_size - 1)
    footer_length = struct.unpack("<I", trailer[:4])[0]
    if trailer[4:] != b"PAR1":
        raise RemoteParquetMetadataError("remote file does not end with a Parquet trailer")
    if footer_length + 8 > file_size:
        raise RemoteParquetMetadataError("footer length exceeds the total file size")

    footer_bytes = footer_length + 8
    if footer_bytes > max_footer_bytes:
        raise RemoteParquetMetadataError(
            f"footer is {footer_bytes} bytes, above the {max_footer_bytes}-byte safety limit"
        )

    footer_start = file_size - footer_bytes
    footer = read_range(footer_start, file_size - 1)
    try:
        metadata = pq.read_metadata(pa.BufferReader(footer))
    except Exception as error:  # PyArrow provides several exception subclasses.
        raise RemoteParquetMetadataError("PyArrow could not parse the Parquet footer") from error

    return RemoteParquetMetadata(
        metadata=metadata,
        footer_bytes=footer_bytes,
        bytes_transferred=len(trailer) + len(footer),
    )


def map_shard_row_groups(
    file_url: str,
    file_size: int,
    *,
    metadata_reader: Callable[..., RemoteParquetMetadata] = read_remote_parquet_metadata,
    max_footer_bytes: int = 1_048_576,
) -> ShardRowGroupMap:
    """Map row-group metadata using the existing safe remote-footer reader.

    Positive intervals between recorded timestamp statistics are reported as
    apparent gaps only. They do not establish incomplete source data.
    """
    remote_metadata = metadata_reader(
        file_url, file_size, max_footer_bytes=max_footer_bytes
    )
    metadata = remote_metadata.metadata
    column_names = metadata.schema.names
    required_columns = {"started_at", "rehash_round"}
    missing_columns = required_columns.difference(column_names)
    if missing_columns:
        raise RemoteParquetMetadataError(
            f"required columns are absent from the Parquet schema: {sorted(missing_columns)}"
        )

    started_at_index = column_names.index("started_at")
    rehash_round_index = column_names.index("rehash_round")
    summaries: list[RowGroupSummary] = []

    for row_group_index in range(metadata.num_row_groups):
        row_group = metadata.row_group(row_group_index)
        columns = [row_group.column(column_index) for column_index in range(row_group.num_columns)]
        started_at_statistics = columns[started_at_index].statistics
        rehash_round_statistics = columns[rehash_round_index].statistics

        started_at_min = (
            started_at_statistics.min
            if started_at_statistics is not None and started_at_statistics.has_min_max
            else None
        )
        started_at_max = (
            started_at_statistics.max
            if started_at_statistics is not None and started_at_statistics.has_min_max
            else None
        )
        rehash_round_min = (
            rehash_round_statistics.min
            if rehash_round_statistics is not None and rehash_round_statistics.has_min_max
            else None
        )
        rehash_round_max = (
            rehash_round_statistics.max
            if rehash_round_statistics is not None and rehash_round_statistics.has_min_max
            else None
        )

        summaries.append(
            RowGroupSummary(
                index=row_group_index,
                num_rows=row_group.num_rows,
                started_at_min=started_at_min,
                started_at_max=started_at_max,
                rehash_round_min=rehash_round_min,
                rehash_round_max=rehash_round_max,
                null_counts={
                    name: column.statistics.null_count
                    if column.statistics is not None
                    else None
                    for name, column in zip(column_names, columns)
                },
                compressed_column_sizes={
                    name: column.total_compressed_size
                    for name, column in zip(column_names, columns)
                },
            )
        )

    overlaps: list[tuple[int, int]] = []
    gaps: list[TimestampGap] = []
    pairs_missing_statistics: list[tuple[int, int]] = []
    comparisons_made = 0
    minima_are_ordered = True
    for current, following in zip(summaries, summaries[1:]):
        pair = (current.index, following.index)
        if (
            current.started_at_min is None
            or current.started_at_max is None
            or following.started_at_min is None
        ):
            pairs_missing_statistics.append(pair)
            continue

        comparisons_made += 1
        if following.started_at_min < current.started_at_min:
            minima_are_ordered = False
        if following.started_at_min < current.started_at_max:
            overlaps.append(pair)
        elif following.started_at_min > current.started_at_max:
            gaps.append(
                TimestampGap(
                    before_group=current.index,
                    after_group=following.index,
                    duration=following.started_at_min - current.started_at_max,
                )
            )

    return ShardRowGroupMap(
        row_groups=tuple(summaries),
        timestamp_minima_are_ordered=minima_are_ordered if comparisons_made else None,
        overlapping_timestamp_pairs=tuple(overlaps),
        apparent_timestamp_gaps=tuple(gaps),
        pairs_missing_timestamp_statistics=tuple(pairs_missing_statistics),
    )


def rank_models_by_distinct_accounts(
    shard_paths: Sequence[str],
    model_metadata_path: str,
    window_start: datetime,
    window_end: datetime,
    rehash_round: int,
    connection: object,
    *,
    source_window_start: datetime | None = None,
    source_window_end: datetime | None = None,
) -> ModelRankingResult:
    """Rank valid model IDs by exact distinct valid accounts across all shards.

    The trace scan projects only ``chute_id``, ``user_id``, ``started_at``, and
    ``rehash_round``. A valid identifier is non-null and non-blank after
    trimming whitespace; nonempty identifiers are otherwise preserved exactly.
    Duplicate model-metadata keys are reported and deliberately not joined.
    Optional source-window bounds are additional half-open restrictions contained
    within the analysis window, useful for a metadata-defined diagnostic subset.
    """
    if not shard_paths:
        raise ValueError("at least one shard path is required")
    if window_start >= window_end:
        raise ValueError("window_start must be earlier than window_end")
    source_window_start = source_window_start or window_start
    source_window_end = source_window_end or window_end
    if source_window_start >= source_window_end:
        raise ValueError("source_window_start must be earlier than source_window_end")
    if source_window_start < window_start or source_window_end > window_end:
        raise ValueError("source window must be contained within the analysis window")

    def sql_path_list(paths: Sequence[str]) -> str:
        return "[" + ", ".join("'" + path.replace("'", "''") + "'" for path in paths) + "]"

    shard_list = sql_path_list(shard_paths)
    metadata_path = "'" + model_metadata_path.replace("'", "''") + "'"
    valid_chute = "chute_id IS NOT NULL AND length(trim(chute_id)) > 0"
    valid_user = "user_id IS NOT NULL AND length(trim(user_id)) > 0"

    ranking_query = f"""
        WITH scoped AS MATERIALIZED (
            SELECT chute_id, user_id
            FROM read_parquet({shard_list})
            WHERE started_at >= ?
              AND started_at < ?
              AND started_at >= ?
              AND started_at < ?
              AND rehash_round = ?
        ),
        per_chute AS (
            SELECT
                chute_id,
                count(*) AS total_requests,
                count(*) FILTER (WHERE {valid_user}) AS valid_account_requests,
                count(*) FILTER (WHERE NOT ({valid_user})) AS invalid_account_requests
            FROM scoped
            GROUP BY chute_id
        ),
        per_account AS (
            SELECT chute_id, user_id, count(*) AS request_count
            FROM scoped
            WHERE {valid_chute} AND {valid_user}
            GROUP BY chute_id, user_id
        ),
        account_metrics AS (
            SELECT
                chute_id,
                count(*) AS distinct_active_accounts,
                max(request_count) AS largest_single_account_valid_requests
            FROM per_account
            GROUP BY chute_id
        ),
        metadata_key_counts AS (
            SELECT chute_id, count(*) AS key_count
            FROM read_parquet({metadata_path})
            GROUP BY chute_id
        ),
        unique_metadata AS (
            SELECT metadata.chute_id, metadata.name, metadata.supported_gpus
            FROM read_parquet({metadata_path}) AS metadata
            JOIN metadata_key_counts AS key_counts USING (chute_id)
            WHERE key_counts.key_count = 1
              AND metadata.chute_id IS NOT NULL
        )
        SELECT
            per_chute.chute_id,
            per_chute.total_requests,
            per_chute.valid_account_requests,
            per_chute.invalid_account_requests,
            account_metrics.distinct_active_accounts,
            account_metrics.largest_single_account_valid_requests,
            unique_metadata.name,
            unique_metadata.supported_gpus,
            CASE
                WHEN metadata_key_counts.key_count > 1 THEN 'duplicate_metadata_key'
                WHEN unique_metadata.chute_id IS NULL THEN 'unmatched'
                ELSE 'matched'
            END AS metadata_status
        FROM per_chute
        LEFT JOIN account_metrics USING (chute_id)
        LEFT JOIN metadata_key_counts USING (chute_id)
        LEFT JOIN unique_metadata USING (chute_id)
        """
    duplicate_rows = connection.execute(
        f"""
        SELECT chute_id, count(*) AS row_count
        FROM read_parquet({metadata_path})
        WHERE chute_id IS NOT NULL
        GROUP BY chute_id
        HAVING count(*) > 1
        ORDER BY chute_id
        """
    ).fetchall()
    null_metadata_key_rows = connection.execute(
        f"SELECT count(*) FROM read_parquet({metadata_path}) WHERE chute_id IS NULL"
    ).fetchone()[0]
    raw_rows = connection.execute(
        ranking_query,
        [
            window_start,
            window_end,
            source_window_start,
            source_window_end,
            rehash_round,
        ],
    ).fetchall()

    total_requests = sum(row[1] for row in raw_rows)
    null_chute_id_requests = sum(row[1] for row in raw_rows if row[0] is None)
    blank_chute_id_requests = sum(
        row[1] for row in raw_rows if row[0] is not None and row[0].strip() == ""
    )
    valid_rows = [row for row in raw_rows if row[0] is not None and row[0].strip() != ""]
    valid_account_requests = sum(row[2] for row in valid_rows)
    invalid_account_requests = sum(row[3] for row in valid_rows)
    data_quality = RankingDataQuality(
        total_requests=total_requests,
        valid_chute_requests=sum(row[1] for row in valid_rows),
        valid_account_requests=valid_account_requests,
        invalid_account_requests=invalid_account_requests,
        null_chute_id_requests=null_chute_id_requests,
        blank_chute_id_requests=blank_chute_id_requests,
    )
    if not data_quality.reconciles:
        raise RuntimeError("data-quality categories did not reconcile to total requests")

    ranking_rows = [
        ModelRankingRow(
            chute_id=row[0],
            distinct_active_accounts=int(row[4] or 0),
            total_requests=int(row[1]),
            valid_account_requests=int(row[2]),
            invalid_account_requests=int(row[3]),
            largest_single_account_valid_requests=int(row[5] or 0),
            largest_single_account_share=float((row[5] or 0) / row[2]) if row[2] else 0.0,
            model_name=row[6],
            supported_gpus=row[7],
            metadata_status=row[8],
        )
        for row in valid_rows
    ]
    ranking_rows.sort(
        key=lambda row: (
            -row.distinct_active_accounts,
            -row.valid_account_requests,
            row.chute_id,
        )
    )

    return ModelRankingResult(
        rows=tuple(ranking_rows),
        data_quality=data_quality,
        duplicate_metadata_keys=tuple(
            DuplicateMetadataKey(chute_id=chute_id, row_count=int(row_count))
            for chute_id, row_count in duplicate_rows
        ),
        null_metadata_key_rows=int(null_metadata_key_rows),
    )


def aggregate_selected_model_account_minutes(
    shard_paths: Sequence[str],
    chute_id: str,
    window_start: datetime,
    window_end: datetime,
    rehash_round: int,
    output_path: Path,
    connection: object,
    *,
    profile_output_path: Path | None = None,
) -> AccountMinuteAggregationResult:
    """Write sparse per-account arrival-minute token aggregates for one model.

    The scan reads only the seven required trace columns and assigns each request
    to the minute containing ``started_at``. It preserves input, output, and
    cached tokens independently. Token values are never altered: sums retain
    recorded finite, non-finite, negative, and fractional values, while explicit
    counters make their quality visible. A null cached-token sum means that no
    request in that account-minute had a known cached-token value.

    The result's conservation checks compare the source's valid-account totals
    with the written account-minute totals in double precision. They are marked
    not meaningful when a non-finite source value prevents numeric comparison.
    Invalid-account requests are not representable as account-minute rows, so
    their token sums are reported separately rather than silently discarded.
    It also records valid per-minute input/output request maxima and approximate
    p50, p99, and p99.9 valid input/output request-size percentiles from the
    staged relation; these are descriptive diagnostics, not filtering rules.
    """
    if not shard_paths:
        raise ValueError("at least one shard path is required")
    if not chute_id or not chute_id.strip():
        raise ValueError("chute_id must be non-empty")
    if window_start >= window_end:
        raise ValueError("window_start must be earlier than window_end")

    def sql_path_list(paths: Sequence[str]) -> str:
        return "[" + ", ".join("'" + path.replace("'", "''") + "'" for path in paths) + "]"

    def sql_literal(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    shard_list = sql_path_list(shard_paths)
    output_literal = sql_literal(str(output_path))
    valid_user = "user_id IS NOT NULL AND length(trim(user_id)) > 0"
    token_fields = ("it", "ot", "ct")

    def valid_token_measurement(field: str) -> str:
        return (
            f"{field} IS NOT NULL AND isfinite({field}) AND {field} >= 0 "
            f"AND {field} = floor({field})"
        )

    connection.execute("DROP TABLE IF EXISTS scoped_model_requests")
    if profile_output_path is not None:
        connection.execute("PRAGMA enable_profiling='json'")
        connection.execute(f"PRAGMA profiling_output={sql_literal(str(profile_output_path))}")
    connection.execute(
        f"""
        CREATE TEMP TABLE scoped_model_requests AS
        SELECT chute_id, user_id, rehash_round, started_at, it, ot, ct
        FROM read_parquet({shard_list})
        WHERE chute_id = ?
          AND started_at >= ?
          AND started_at < ?
          AND rehash_round = ?
        """,
        [chute_id, window_start, window_end, rehash_round],
    )
    if profile_output_path is not None:
        connection.execute("PRAGMA disable_profiling")

    token_audit_expressions: list[str] = []
    for field in token_fields:
        token_audit_expressions.extend(
            [
                f"count(*) FILTER (WHERE {field} IS NULL) AS {field}_null_values",
                f"count(*) FILTER (WHERE {field} IS NOT NULL) AS {field}_non_null_values",
                (
                    f"count(*) FILTER (WHERE {valid_token_measurement(field)}) "
                    f"AS {field}_valid_values"
                ),
                f"count(*) FILTER (WHERE {field} IS NOT NULL AND {field} < 0) AS {field}_negative_values",
                (
                    f"count(*) FILTER (WHERE {field} IS NOT NULL AND NOT isfinite({field})) "
                    f"AS {field}_non_finite_values"
                ),
                f"sum(CAST({field} AS DOUBLE)) AS {field}_source_all_requests_sum",
                (
                    f"count(*) FILTER (WHERE {field} IS NOT NULL AND isfinite({field}) "
                    f"AND {field} != floor({field})) AS {field}_non_integer_values"
                ),
                (
                    f"count(*) FILTER (WHERE {field} IS NOT NULL AND isfinite({field}) "
                    f"AND {field} = 0) AS {field}_zero_values"
                ),
                (
                    f"sum(CAST({field} AS DOUBLE)) FILTER (WHERE {valid_user}) "
                    f"AS {field}_source_valid_account_sum"
                ),
                (
                    f"sum(CAST({field} AS DOUBLE)) FILTER (WHERE NOT ({valid_user})) "
                    f"AS {field}_excluded_invalid_account_sum"
                ),
                (
                    f"count(*) FILTER (WHERE {valid_user} AND {field} IS NOT NULL "
                    f"AND NOT isfinite({field})) AS {field}_valid_account_non_finite_values"
                ),
            ]
        )

    audit_row = connection.execute(
        f"""
        SELECT
            count(*) AS total_requests,
            count(*) FILTER (WHERE {valid_user}) AS valid_account_requests,
            count(*) FILTER (WHERE NOT ({valid_user})) AS invalid_account_requests,
            count(DISTINCT user_id) FILTER (WHERE {valid_user}) AS distinct_valid_accounts,
            {", ".join(token_audit_expressions)}
        FROM scoped_model_requests
        """
    ).fetchone()
    columns = [description[0] for description in connection.description]
    audit_values = dict(zip(columns, audit_row))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    connection.execute(
        f"""
        COPY (
            SELECT
                chute_id,
                user_id,
                rehash_round,
                date_trunc('minute', started_at) AS minute_start,
                count(*) AS request_count,
                {", ".join(f"sum(CAST({field} AS DOUBLE)) AS {field}_tokens_sum" for field in token_fields)},
                {", ".join(f"max(CAST({field} AS DOUBLE)) FILTER (WHERE {valid_token_measurement(field)}) AS {field}_max_valid_request_tokens" for field in ("it", "ot"))},
                {", ".join(f"count(*) FILTER (WHERE {field} IS NOT NULL) AS {field}_known_value_requests" for field in token_fields)},
                {", ".join(f"count(*) FILTER (WHERE {field} IS NULL) AS {field}_missing_value_requests" for field in token_fields)},
                {", ".join(f"count(*) FILTER (WHERE {field} IS NOT NULL AND {field} < 0) AS {field}_negative_value_requests" for field in token_fields)},
                {", ".join(f"count(*) FILTER (WHERE {field} IS NOT NULL AND NOT isfinite({field})) AS {field}_non_finite_value_requests" for field in token_fields)},
                {", ".join(f"count(*) FILTER (WHERE {field} IS NOT NULL AND isfinite({field}) AND {field} != floor({field})) AS {field}_non_integer_value_requests" for field in token_fields)},
                {", ".join(f"count(*) FILTER (WHERE {field} IS NOT NULL AND isfinite({field}) AND {field} = 0) AS {field}_zero_value_requests" for field in token_fields)}
            FROM scoped_model_requests
            WHERE {valid_user}
            GROUP BY chute_id, user_id, rehash_round, date_trunc('minute', started_at)
            ORDER BY user_id, minute_start
        ) TO {output_literal} (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    aggregate_row = connection.execute(
        f"""
        SELECT
            count(*) AS account_minute_rows,
            {", ".join(f"sum({field}_tokens_sum) AS {field}_aggregate_sum" for field in token_fields)}
        FROM read_parquet({output_literal})
        """
    ).fetchone()
    aggregate_columns = [description[0] for description in connection.description]
    aggregate_values = dict(zip(aggregate_columns, aggregate_row))

    percentile_row = connection.execute(
        f"""
        SELECT
            approx_quantile(CAST(it AS DOUBLE), 0.5) FILTER (WHERE {valid_token_measurement("it")}) AS it_p50,
            approx_quantile(CAST(it AS DOUBLE), 0.99) FILTER (WHERE {valid_token_measurement("it")}) AS it_p99,
            approx_quantile(CAST(it AS DOUBLE), 0.999) FILTER (WHERE {valid_token_measurement("it")}) AS it_p999,
            approx_quantile(CAST(ot AS DOUBLE), 0.5) FILTER (WHERE {valid_token_measurement("ot")}) AS ot_p50,
            approx_quantile(CAST(ot AS DOUBLE), 0.99) FILTER (WHERE {valid_token_measurement("ot")}) AS ot_p99,
            approx_quantile(CAST(ot AS DOUBLE), 0.999) FILTER (WHERE {valid_token_measurement("ot")}) AS ot_p999
        FROM scoped_model_requests
        """
    ).fetchone()
    percentile_columns = [description[0] for description in connection.description]
    percentile_values = dict(zip(percentile_columns, percentile_row))

    token_audits: dict[str, TokenValueAudit] = {}
    token_conservation: dict[str, TokenConservation] = {}
    for field in token_fields:
        extreme = connection.execute(
            f"""
            SELECT CAST({field} AS DOUBLE), user_id, date_trunc('minute', started_at)
            FROM scoped_model_requests
            WHERE {field} IS NOT NULL AND isfinite({field})
            ORDER BY CAST({field} AS DOUBLE) DESC, date_trunc('minute', started_at), user_id NULLS LAST
            LIMIT 1
            """
        ).fetchone()
        token_audits[field] = TokenValueAudit(
            null_values=int(audit_values[f"{field}_null_values"]),
            non_null_values=int(audit_values[f"{field}_non_null_values"]),
            valid_values=int(audit_values[f"{field}_valid_values"]),
            negative_values=int(audit_values[f"{field}_negative_values"]),
            non_finite_values=int(audit_values[f"{field}_non_finite_values"]),
            non_integer_values=int(audit_values[f"{field}_non_integer_values"]),
            zero_values=int(audit_values[f"{field}_zero_values"]),
            maximum_finite_value=float(extreme[0]) if extreme is not None else None,
            maximum_finite_user_id=extreme[1] if extreme is not None else None,
            maximum_finite_minute=extreme[2] if extreme is not None else None,
        )
        source_sum = audit_values[f"{field}_source_valid_account_sum"]
        aggregate_sum = aggregate_values[f"{field}_aggregate_sum"]
        non_finite_count = int(audit_values[f"{field}_valid_account_non_finite_values"])
        meaningful = non_finite_count == 0
        source_float = float(source_sum) if source_sum is not None else None
        aggregate_float = float(aggregate_sum) if aggregate_sum is not None else None
        if meaningful and source_float is not None and aggregate_float is not None:
            difference = aggregate_float - source_float
            tolerance = max(1e-9, abs(source_float) * 1e-12)
        elif meaningful and source_float is None and aggregate_float is None:
            difference = 0.0
            tolerance = 1e-9
        else:
            difference = None
            tolerance = None
        token_conservation[field] = TokenConservation(
            source_all_requests_sum=(
                float(audit_values[f"{field}_source_all_requests_sum"])
                if audit_values[f"{field}_source_all_requests_sum"] is not None
                else None
            ),
            source_valid_account_sum=source_float,
            aggregate_sum=aggregate_float,
            excluded_invalid_account_sum=(
                float(audit_values[f"{field}_excluded_invalid_account_sum"])
                if audit_values[f"{field}_excluded_invalid_account_sum"] is not None
                else None
            ),
            meaningful=meaningful,
            difference=difference,
            tolerance=tolerance,
        )

    data_quality = AccountMinuteDataQuality(
        total_requests=int(audit_values["total_requests"]),
        valid_account_requests=int(audit_values["valid_account_requests"]),
        invalid_account_requests=int(audit_values["invalid_account_requests"]),
        distinct_valid_accounts=int(audit_values["distinct_valid_accounts"]),
        account_minute_rows=int(aggregate_values["account_minute_rows"]),
    )
    if not data_quality.reconciles:
        raise RuntimeError("account-ID data-quality categories did not reconcile")

    request_size_percentiles = {
        field: RequestSizePercentiles(
            p50=(float(percentile_values[f"{field}_p50"]) if percentile_values[f"{field}_p50"] is not None else None),
            p99=(float(percentile_values[f"{field}_p99"]) if percentile_values[f"{field}_p99"] is not None else None),
            p999=(float(percentile_values[f"{field}_p999"]) if percentile_values[f"{field}_p999"] is not None else None),
            method="approx_quantile",
        )
        for field in ("it", "ot")
    }

    return AccountMinuteAggregationResult(
        output_path=output_path,
        data_quality=data_quality,
        token_audits=token_audits,
        token_conservation=token_conservation,
        request_size_percentiles=request_size_percentiles,
    )


def aggregate_filtered_token_scenarios(
    source_path: str,
    chute_id: str,
    window_start: datetime,
    window_end: datetime,
    rehash_round: int,
    scenario_input_caps: Mapping[str, int | None],
    output_directory: Path,
    connection: object,
) -> FilteredTokenScenariosResult:
    """Create sparse, request-level-filtered account-minute derivatives locally.

    The immutable request-level source is projected and scoped into one temporary
    DuckDB relation.  Each scenario subsequently reads that local relation, not
    the immutable Parquet source.  This deliberately avoids a five-way exploded
    intermediate relation while ensuring that all scenarios share exactly the
    same input population.  A request is included only when its account is
    nonblank and both ``it`` and ``ot`` are non-null, finite, non-negative,
    integer-valued measurements; a scenario cap then applies to ``it`` only.

    ``ct`` is never an inclusion criterion.  Its known/missing counters and a
    nullable sum are retained so all-null groups continue to mean unknown, not
    zero cached tokens.  Offered demand is written separately before token
    filtering, allowing missing-token and cap-excluded invocations to remain
    visible without altering the immutable source.
    """
    if not source_path:
        raise ValueError("source_path must be non-empty")
    if not chute_id or not chute_id.strip():
        raise ValueError("chute_id must be non-empty")
    if window_start >= window_end:
        raise ValueError("window_start must be earlier than window_end")
    if not scenario_input_caps:
        raise ValueError("at least one scenario is required")
    if len(set(scenario_input_caps)) != len(scenario_input_caps):
        raise ValueError("scenario identifiers must be unique")
    for scenario_id, cap in scenario_input_caps.items():
        if not scenario_id or not scenario_id.strip():
            raise ValueError("scenario identifiers must be non-empty")
        if cap is not None and (not isinstance(cap, int) or cap < 0):
            raise ValueError("input-token caps must be non-negative integers or None")

    def sql_literal(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    def finite_nonnegative_integer(field: str) -> str:
        return (
            f"{field} IS NOT NULL AND isfinite({field}) AND {field} >= 0 "
            f"AND {field} = floor({field})"
        )

    source_literal = sql_literal(source_path)
    valid_user = "user_id IS NOT NULL AND length(trim(user_id)) > 0"
    valid_it = finite_nonnegative_integer("it")
    valid_ot = finite_nonnegative_integer("ot")
    token_valid = f"({valid_user}) AND ({valid_it}) AND ({valid_ot})"

    output_directory.mkdir(parents=True, exist_ok=True)
    connection.execute("DROP TABLE IF EXISTS filtered_token_source_stage")
    connection.execute(
        f"""
        CREATE TEMP TABLE filtered_token_source_stage AS
        SELECT chute_id, user_id, rehash_round, started_at, it, ot, ct
        FROM read_parquet({source_literal})
        WHERE chute_id = ?
          AND rehash_round = ?
          AND started_at >= ?
          AND started_at < ?
        """,
        [chute_id, rehash_round, window_start, window_end],
    )

    source_row = connection.execute(
        f"""
        SELECT
            count(*) AS offered_requests,
            count(*) FILTER (WHERE {valid_user}) AS valid_account_offered_requests,
            count(*) FILTER (WHERE NOT ({valid_user})) AS invalid_account_offered_requests,
            count(DISTINCT user_id) FILTER (WHERE {valid_user}) AS offered_distinct_valid_accounts,
            count(*) FILTER (WHERE it IS NULL AND ot IS NULL) AS both_it_ot_missing_requests,
            count(*) FILTER (WHERE it IS NULL AND ot IS NOT NULL) AS it_only_missing_requests,
            count(*) FILTER (WHERE it IS NOT NULL AND ot IS NULL) AS ot_only_missing_requests,
            count(*) FILTER (WHERE ct IS NULL) AS ct_missing_requests,
            count(*) FILTER (WHERE ct IS NOT NULL) AS ct_known_requests,
            count(*) FILTER (WHERE {valid_it}) AS valid_it_requests,
            count(*) FILTER (WHERE {valid_ot}) AS valid_ot_requests,
            sum(CAST(it AS DOUBLE)) FILTER (WHERE {valid_it}) AS valid_it_sum,
            sum(CAST(ot AS DOUBLE)) FILTER (WHERE {valid_ot}) AS valid_ot_sum
        FROM filtered_token_source_stage
        """
    ).fetchone()
    source_columns = [item[0] for item in connection.description]
    source_metrics = dict(zip(source_columns, source_row))
    source_metrics = {key: (int(value) if isinstance(value, int) else value) for key, value in source_metrics.items()}

    offered_path = output_directory / "step_2_deepseek_v3_0324_offered_account_minute_demand.parquet"
    offered_literal = sql_literal(str(offered_path))
    connection.execute(
        f"""
        COPY (
            SELECT
                chute_id,
                user_id,
                rehash_round,
                date_trunc('minute', started_at) AS minute_start,
                count(*) AS offered_request_count,
                count(*) FILTER (WHERE {valid_it} AND {valid_ot}) AS jointly_valid_token_requests,
                count(*) FILTER (WHERE it IS NULL AND ot IS NULL) AS jointly_missing_it_ot_requests,
                count(*) FILTER (WHERE it IS NULL AND ot IS NOT NULL) AS it_only_missing_requests,
                count(*) FILTER (WHERE it IS NOT NULL AND ot IS NULL) AS ot_only_missing_requests,
                count(*) FILTER (WHERE ct IS NULL) AS ct_missing_value_requests,
                count(*) FILTER (WHERE ct IS NOT NULL) AS ct_known_value_requests,
                sum(CAST(ct AS DOUBLE)) AS ct_tokens_sum
            FROM filtered_token_source_stage
            WHERE {valid_user}
            GROUP BY chute_id, user_id, rehash_round, date_trunc('minute', started_at)
            ORDER BY user_id, minute_start
        ) TO {offered_literal} (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    expected_minutes = int((window_end - window_start).total_seconds() // 60)
    if expected_minutes <= 0:
        raise RuntimeError("observation window has no whole minutes")
    scenario_results: list[FilteredTokenScenarioResult] = []
    minute_rankings: dict[str, dict[str, dict[datetime, int]]] = {}

    for scenario_id, cap in scenario_input_caps.items():
        cap_predicate = "TRUE" if cap is None else f"it <= {cap}"
        included = f"({token_valid}) AND ({cap_predicate})"
        classification = f"""
            CASE
                WHEN NOT ({valid_user}) THEN 'invalid_account'
                WHEN it IS NULL OR ot IS NULL THEN 'missing_it_or_ot'
                WHEN NOT isfinite(it) OR NOT isfinite(ot) THEN 'non_finite_it_or_ot'
                WHEN it < 0 OR ot < 0 THEN 'negative_it_or_ot'
                WHEN it != floor(it) OR ot != floor(ot) THEN 'non_integer_it_or_ot'
                WHEN NOT ({cap_predicate}) THEN 'input_above_cap'
                ELSE 'included'
            END
        """
        stats_row = connection.execute(
            f"""
            WITH classified AS (
                SELECT *, {classification} AS exclusion_reason
                FROM filtered_token_source_stage
            )
            SELECT
                count(*) AS total_requests,
                count(*) FILTER (WHERE exclusion_reason = 'included') AS included_requests,
                count(*) FILTER (WHERE exclusion_reason <> 'included') AS excluded_requests,
                count(*) FILTER (WHERE exclusion_reason = 'invalid_account') AS invalid_account_requests,
                count(*) FILTER (WHERE exclusion_reason = 'missing_it_or_ot') AS missing_it_or_ot_requests,
                count(*) FILTER (WHERE exclusion_reason = 'non_finite_it_or_ot') AS non_finite_it_or_ot_requests,
                count(*) FILTER (WHERE exclusion_reason = 'negative_it_or_ot') AS negative_it_or_ot_requests,
                count(*) FILTER (WHERE exclusion_reason = 'non_integer_it_or_ot') AS non_integer_it_or_ot_requests,
                count(*) FILTER (WHERE exclusion_reason = 'input_above_cap') AS input_above_cap_requests,
                sum(CAST(it AS DOUBLE)) FILTER (WHERE exclusion_reason = 'included') AS included_it_tokens,
                sum(CAST(ot AS DOUBLE)) FILTER (WHERE exclusion_reason = 'included') AS included_ot_tokens,
                sum(CAST(it AS DOUBLE)) FILTER (WHERE exclusion_reason <> 'included' AND {valid_it}) AS excluded_known_valid_it_tokens,
                sum(CAST(ot AS DOUBLE)) FILTER (WHERE exclusion_reason <> 'included' AND {valid_ot}) AS excluded_known_valid_ot_tokens,
                count(DISTINCT user_id) FILTER (WHERE exclusion_reason = 'included') AS included_distinct_accounts
            FROM classified
            """
        ).fetchone()
        stats_columns = [item[0] for item in connection.description]
        metrics: dict[str, Any] = dict(zip(stats_columns, stats_row))
        for key, value in list(metrics.items()):
            if isinstance(value, int):
                metrics[key] = int(value)
            elif value is not None:
                metrics[key] = float(value)
        if metrics["total_requests"] != metrics["included_requests"] + metrics["excluded_requests"]:
            raise RuntimeError(f"scenario {scenario_id} request categories did not reconcile")

        output_path = output_directory / f"step_2_deepseek_v3_0324_{scenario_id}_account_minute_tokens.parquet"
        output_literal = sql_literal(str(output_path))
        connection.execute(
            f"""
            COPY (
                SELECT
                    chute_id,
                    user_id,
                    rehash_round,
                    date_trunc('minute', started_at) AS minute_start,
                    count(*) AS request_count,
                    sum(CAST(it AS DOUBLE)) AS it_tokens_sum,
                    sum(CAST(ot AS DOUBLE)) AS ot_tokens_sum,
                    sum(CAST(ct AS DOUBLE)) AS ct_tokens_sum,
                    max(CAST(it AS DOUBLE)) AS it_max_valid_request_tokens,
                    max(CAST(ot AS DOUBLE)) AS ot_max_valid_request_tokens,
                    count(*) FILTER (WHERE ct IS NOT NULL) AS ct_known_value_requests,
                    count(*) FILTER (WHERE ct IS NULL) AS ct_missing_value_requests
                FROM filtered_token_source_stage
                WHERE {included}
                GROUP BY chute_id, user_id, rehash_round, date_trunc('minute', started_at)
                ORDER BY user_id, minute_start
            ) TO {output_literal} (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )

        derived_row = connection.execute(
            f"""
            SELECT
                count(*) AS account_minute_rows,
                count(DISTINCT user_id) AS derived_distinct_accounts,
                count(DISTINCT minute_start) AS nonzero_workload_minutes,
                sum(request_count) AS derived_included_requests,
                sum(it_tokens_sum) AS derived_it_tokens,
                sum(ot_tokens_sum) AS derived_ot_tokens,
                count(*) FILTER (WHERE ct_tokens_sum IS NULL) AS all_null_ct_account_minutes,
                sum(ct_known_value_requests) AS derived_ct_known_requests,
                sum(ct_missing_value_requests) AS derived_ct_missing_requests
            FROM read_parquet({output_literal})
            """
        ).fetchone()
        derived_columns = [item[0] for item in connection.description]
        derived = dict(zip(derived_columns, derived_row))
        for key, value in derived.items():
            if isinstance(value, int):
                metrics[key] = int(value)
            elif value is None:
                metrics[key] = None
            else:
                metrics[key] = float(value)
        if metrics["derived_included_requests"] != metrics["included_requests"]:
            raise RuntimeError(f"scenario {scenario_id} source-to-derived request counts disagree")
        if metrics["derived_distinct_accounts"] != metrics["included_distinct_accounts"]:
            raise RuntimeError(f"scenario {scenario_id} source-to-derived account counts disagree")
        for field in ("it", "ot"):
            source_total = metrics[f"included_{field}_tokens"]
            derived_total = metrics[f"derived_{field}_tokens"]
            difference = float(derived_total - source_total)
            tolerance = max(1e-9, abs(float(source_total)) * 1e-12)
            metrics[f"{field}_conservation_difference"] = difference
            metrics[f"{field}_conservation_tolerance"] = tolerance
            if abs(difference) > tolerance:
                raise RuntimeError(f"scenario {scenario_id} {field} token conservation failed")
        if metrics["derived_ct_known_requests"] + metrics["derived_ct_missing_requests"] != metrics["included_requests"]:
            raise RuntimeError(f"scenario {scenario_id} cached-token counters did not reconcile")

        # Rank every normalized minute, including zero-included-workload minutes.
        ranked_rows = connection.execute(
            f"""
            WITH minute_grid AS (
                SELECT minute_start
                FROM generate_series(?::TIMESTAMP, ?::TIMESTAMP - INTERVAL 1 MINUTE, INTERVAL 1 MINUTE)
                    AS grid(minute_start)
            ), totals AS (
                SELECT minute_start, sum(request_count) AS request_count,
                       sum(it_tokens_sum) AS it_tokens, sum(ot_tokens_sum) AS ot_tokens
                FROM read_parquet({output_literal})
                GROUP BY minute_start
            )
            SELECT grid.minute_start,
                   coalesce(totals.request_count, 0) AS request_count,
                   coalesce(totals.it_tokens, 0.0) AS it_tokens,
                   coalesce(totals.ot_tokens, 0.0) AS ot_tokens
            FROM minute_grid AS grid
            LEFT JOIN totals USING (minute_start)
            ORDER BY grid.minute_start
            """,
            [window_start, window_end],
        ).fetchall()
        if len(ranked_rows) != expected_minutes:
            raise RuntimeError(f"scenario {scenario_id} minute grid has {len(ranked_rows)}, expected {expected_minutes}")
        minute_values = [
            {"minute_start": row[0], "request_count": int(row[1]), "it_tokens": float(row[2]), "ot_tokens": float(row[3])}
            for row in ranked_rows
        ]
        rankings = {
            metric: {
                item["minute_start"]: index + 1
                for index, item in enumerate(sorted(minute_values, key=lambda value: (-value[metric], value["minute_start"])))
            }
            for metric in ("request_count", "it_tokens", "ot_tokens")
        }
        minute_rankings[scenario_id] = rankings
        top_count = (expected_minutes + 99) // 100
        for metric in ("request_count", "it_tokens", "ot_tokens"):
            top = sorted(minute_values, key=lambda value: (-value[metric], value["minute_start"]))[0]
            metrics[f"peak_{metric}"] = {
                "minute_start": top["minute_start"].isoformat(sep=" "),
                "value": top[metric],
                "rank": 1,
            }
            metrics[f"top_one_percent_{metric}_minutes"] = [
                item["minute_start"].isoformat(sep=" ")
                for item in sorted(minute_values, key=lambda value: (-value[metric], value["minute_start"]))[:top_count]
            ]

        concentration_rows = connection.execute(
            f"""
            WITH classified AS (
                SELECT user_id, date_trunc('minute', started_at) AS minute_start, it, ot,
                       {classification} AS exclusion_reason
                FROM filtered_token_source_stage
            ), excluded AS (
                SELECT * FROM classified
                WHERE exclusion_reason <> 'included' AND user_id IS NOT NULL AND length(trim(user_id)) > 0
            ), by_account AS (
                SELECT user_id, count(*) AS requests
                FROM excluded GROUP BY user_id ORDER BY requests DESC, user_id ASC LIMIT 10
            ), by_minute AS (
                SELECT minute_start, count(*) AS requests
                FROM excluded GROUP BY minute_start ORDER BY requests DESC, minute_start ASC LIMIT 10
            )
            SELECT
                (SELECT count(*) FROM excluded) AS valid_account_excluded_requests,
                (SELECT count(DISTINCT user_id) FROM excluded) AS affected_accounts,
                (SELECT count(DISTINCT minute_start) FROM excluded) AS affected_minutes,
                (SELECT list(struct_pack(identifier := user_id, requests := requests)) FROM by_account) AS top_accounts,
                (SELECT list(struct_pack(identifier := minute_start, requests := requests)) FROM by_minute) AS top_minutes
            """
        ).fetchone()
        concentration = {
            "valid_account_excluded_requests": int(concentration_rows[0]),
            "affected_accounts": int(concentration_rows[1]),
            "affected_minutes": int(concentration_rows[2]),
            "top_accounts": concentration_rows[3] or [],
            "top_minutes": concentration_rows[4] or [],
        }
        for entries in (concentration["top_accounts"], concentration["top_minutes"]):
            for entry in entries:
                if isinstance(entry.get("identifier"), datetime):
                    entry["identifier"] = entry["identifier"].isoformat(sep=" ")
        metrics["excluded_concentration"] = concentration
        scenario_results.append(
            FilteredTokenScenarioResult(
                scenario_id=scenario_id,
                input_token_cap=cap,
                output_path=output_path,
                metrics=metrics,
            )
        )

    primary_id = next(iter(scenario_input_caps))
    primary_result = next(result for result in scenario_results if result.scenario_id == primary_id)
    top_count = (expected_minutes + 99) // 100
    for result in scenario_results:
        comparison: dict[str, Any] = {"against_primary": result.scenario_id != primary_id}
        for metric in ("request_count", "it_tokens", "ot_tokens"):
            primary_top = set(sorted(minute_rankings[primary_id][metric], key=minute_rankings[primary_id][metric].get)[:top_count])
            scenario_top = set(sorted(minute_rankings[result.scenario_id][metric], key=minute_rankings[result.scenario_id][metric].get)[:top_count])
            primary_peak = min(minute_rankings[primary_id][metric], key=minute_rankings[primary_id][metric].get)
            comparison[metric] = {
                "top_one_percent_overlap_minutes": len(primary_top & scenario_top),
                "primary_peak_rank_in_scenario": minute_rankings[result.scenario_id][metric][primary_peak],
                "scenario_peak_rank_in_primary": minute_rankings[primary_id][metric][
                    min(minute_rankings[result.scenario_id][metric], key=minute_rankings[result.scenario_id][metric].get)
                ],
            }
        result.metrics["minute_ranking_comparison"] = comparison
    primary_result.metrics["minute_ranking_comparison"]["against_primary"] = False

    return FilteredTokenScenariosResult(
        offered_demand_path=offered_path,
        source_metrics=source_metrics,
        scenarios=tuple(scenario_results),
    )


def summarize_account_minute_derivative(
    derivative_path: str,
    connection: object,
) -> tuple[AccountMinuteDerivativeSummary, tuple[str, ...], tuple[str, ...]]:
    """Return exact primary-derivative totals and deterministic account rankings.

    The returned account order is ascending ``user_id`` for reproducible random
    draws.  The second returned tuple is the fixed top-ten input-token account
    set, ranked before any draw by input volume descending then ``user_id``.
    """
    if not derivative_path:
        raise ValueError("derivative_path must be non-empty")

    literal = "'" + derivative_path.replace("'", "''") + "'"
    row = connection.execute(
        f"""
        SELECT
            count(DISTINCT user_id) AS distinct_accounts,
            count(*) AS account_minute_rows,
            sum(request_count) AS request_count,
            sum(it_tokens_sum) AS input_tokens,
            sum(ot_tokens_sum) AS output_tokens
        FROM read_parquet({literal})
        """
    ).fetchone()
    summary = AccountMinuteDerivativeSummary(
        distinct_accounts=int(row[0]),
        account_minute_rows=int(row[1]),
        request_count=int(row[2]),
        input_tokens=float(row[3]),
        output_tokens=float(row[4]),
    )
    account_order = tuple(
        item[0]
        for item in connection.execute(
            f"SELECT DISTINCT user_id FROM read_parquet({literal}) ORDER BY user_id"
        ).fetchall()
    )
    top_input_accounts = tuple(
        item[0]
        for item in connection.execute(
            f"""
            SELECT user_id
            FROM read_parquet({literal})
            GROUP BY user_id
            ORDER BY sum(it_tokens_sum) DESC, user_id ASC
            LIMIT 10
            """
        ).fetchall()
    )
    if len(account_order) != summary.distinct_accounts:
        raise RuntimeError("account ordering did not reconcile with derivative account count")
    return summary, account_order, top_input_accounts


def _derived_seed(master_seed: int, draw_index: int, label: str) -> int:
    """Produce a stable, order-independent Python-RNG seed for one draw stream."""
    if not isinstance(master_seed, int):
        raise ValueError("master_seed must be an integer")
    if draw_index < 0:
        raise ValueError("draw_index must be non-negative")
    digest = hashlib.sha256(f"{master_seed}|{draw_index}|{label}".encode("utf-8")).digest()
    return int.from_bytes(digest[:16], "big")


def make_account_rotation_offsets(
    account_order: Sequence[str],
    *,
    master_seed: int,
    draw_index: int,
    day_minutes: int = 1_440,
    days: int = 14,
) -> tuple[AccountRotationOffsets, ...]:
    """Generate coupled whole-day, minute, and within-week offsets.

    Accounts must be supplied in deterministic order.  Offsets are generated
    from separate named Mersenne-Twister streams so adding a later experiment
    cannot change the already-approved primary offsets.  A minute offset is the
    sum of its coupled whole-day component and an independent within-day term.
    """
    if day_minutes <= 0 or days <= 0 or days % 2:
        raise ValueError("day_minutes must be positive and days must be positive and even")
    if len(set(account_order)) != len(account_order) or any(not account for account in account_order):
        raise ValueError("account_order must contain unique non-empty account IDs")
    whole_rng = random.Random(_derived_seed(master_seed, draw_index, "whole_day"))
    minute_rng = random.Random(_derived_seed(master_seed, draw_index, "within_day"))
    first_rng = random.Random(_derived_seed(master_seed, draw_index, "first_half"))
    second_rng = random.Random(_derived_seed(master_seed, draw_index, "second_half"))
    half_days = days // 2
    return tuple(
        AccountRotationOffsets(
            user_id=user_id,
            whole_day_offset_minutes=whole_rng.randrange(days) * day_minutes,
            within_day_offset_minutes=minute_rng.randrange(day_minutes),
            first_half_offset_minutes=first_rng.randrange(half_days) * day_minutes,
            second_half_offset_minutes=second_rng.randrange(half_days) * day_minutes,
        )
        for user_id in account_order
    )


def empirical_p99(values: Sequence[float | int]) -> float:
    """Return inverse-CDF p99 using the approved ascending order statistic."""
    if not values:
        raise ValueError("values must not be empty")
    position = (99 * len(values) + 99) // 100  # ceil(0.99 * n), 1-indexed
    return float(sorted(values)[position - 1])


def rank_busiest_minute_indices(values: Sequence[float | int]) -> tuple[int, ...]:
    """Rank minute positions by demand descending, then normalized minute order."""
    return tuple(sorted(range(len(values)), key=lambda index: (-values[index], index)))


def _vector_metrics(vector: MinuteDemandVector) -> dict[str, float | int]:
    """Compute exact order-statistic and maximum summaries for one vector."""
    return {
        "minutes": len(vector.minute_starts),
        "request_count_total": sum(vector.request_counts),
        "input_tokens_total": float(sum(vector.input_tokens)),
        "output_tokens_total": float(sum(vector.output_tokens)),
        "request_count_p99": empirical_p99(vector.request_counts),
        "input_tokens_p99": empirical_p99(vector.input_tokens),
        "output_tokens_p99": empirical_p99(vector.output_tokens),
        "request_count_max": max(vector.request_counts),
        "input_tokens_max": max(vector.input_tokens),
        "output_tokens_max": max(vector.output_tokens),
    }


def rotate_account_minute_derivative(
    derivative_path: str,
    window_start: datetime,
    window_end: datetime,
    offsets: Sequence[AccountRotationOffsets],
    experiment: str,
    connection: object,
    *,
    day_minutes: int = 1_440,
    top_fixed_accounts: Sequence[str] = (),
) -> MinuteDemandVector:
    """Aggregate one sparse account-minute derivative under an approved rotation.

    ``experiment`` is deliberately limited to the four approved initial cases:
    ``whole_day``, ``top10_fixed``, ``random_minute``, and ``within_week``.
    The function materializes only a small account-offset table and one dense
    aggregate minute vector.  It neither creates a dense account-by-minute
    matrix nor writes shifted account-minute data.
    """
    if not derivative_path:
        raise ValueError("derivative_path must be non-empty")
    if window_start >= window_end:
        raise ValueError("window_start must precede window_end")
    if day_minutes <= 0:
        raise ValueError("day_minutes must be positive")
    total_minutes = int((window_end - window_start).total_seconds() // 60)
    if total_minutes <= 0 or total_minutes % day_minutes:
        raise ValueError("window must contain an exact positive number of complete days")
    days = total_minutes // day_minutes
    if days % 2:
        raise ValueError("within-week rotation requires an even number of days")
    if experiment not in {"whole_day", "top10_fixed", "random_minute", "within_week"}:
        raise ValueError("experiment is not an approved initial rotation")
    if len(offsets) == 0 or len({item.user_id for item in offsets}) != len(offsets):
        raise ValueError("offsets must contain one entry per unique account")
    offset_ids = {item.user_id for item in offsets}
    unknown_fixed = set(top_fixed_accounts) - offset_ids
    if unknown_fixed:
        raise ValueError("top_fixed_accounts must be contained in offsets")

    top_fixed_set = set(top_fixed_accounts)
    offsets_table = pa.table(
        {
            "user_id": pa.array([item.user_id for item in offsets], type=pa.string()),
            "whole_day_offset_minutes": pa.array([item.whole_day_offset_minutes for item in offsets], type=pa.int32()),
            "within_day_offset_minutes": pa.array([item.within_day_offset_minutes for item in offsets], type=pa.int32()),
            "first_half_offset_minutes": pa.array([item.first_half_offset_minutes for item in offsets], type=pa.int32()),
            "second_half_offset_minutes": pa.array([item.second_half_offset_minutes for item in offsets], type=pa.int32()),
            "is_top_fixed": pa.array([item.user_id in top_fixed_set for item in offsets], type=pa.bool_()),
        }
    )
    connection.register("rotation_offsets_input", offsets_table)
    try:
        connection.execute("CREATE OR REPLACE TEMP TABLE rotation_offsets AS SELECT * FROM rotation_offsets_input")
        literal = "'" + derivative_path.replace("'", "''") + "'"
        if experiment == "whole_day":
            shift = "whole_day_offset_minutes"
        elif experiment == "top10_fixed":
            shift = "CASE WHEN is_top_fixed THEN 0 ELSE whole_day_offset_minutes END"
        elif experiment == "random_minute":
            shift = "whole_day_offset_minutes + within_day_offset_minutes"
        else:
            half_minutes = total_minutes // 2
            shift = (
                f"CASE WHEN minute_index < {half_minutes} "
                f"THEN (minute_index + first_half_offset_minutes) % {half_minutes} "
                f"ELSE {half_minutes} + ((minute_index - {half_minutes} + second_half_offset_minutes) % {half_minutes}) END"
            )
        mapped_index = f"((minute_index + ({shift})) % {total_minutes})" if experiment != "within_week" else shift
        rows = connection.execute(
            f"""
            WITH scoped AS (
                SELECT
                    date_diff('minute', ?::TIMESTAMP, source.minute_start) AS minute_index,
                    source.request_count,
                    source.it_tokens_sum,
                    source.ot_tokens_sum,
                    offsets.*
                FROM read_parquet({literal}) AS source
                INNER JOIN rotation_offsets AS offsets USING (user_id)
                WHERE source.minute_start >= ?::TIMESTAMP
                  AND source.minute_start < ?::TIMESTAMP
            ), shifted AS (
                SELECT
                    {mapped_index} AS minute_index,
                    sum(request_count) AS request_count,
                    sum(it_tokens_sum) AS input_tokens,
                    sum(ot_tokens_sum) AS output_tokens
                FROM scoped
                GROUP BY 1
            ), minute_grid AS (
                SELECT minute_index
                FROM generate_series(0, ? - 1) AS grid(minute_index)
            )
            SELECT
                ?::TIMESTAMP + minute_grid.minute_index * INTERVAL 1 MINUTE AS minute_start,
                coalesce(shifted.request_count, 0) AS request_count,
                coalesce(shifted.input_tokens, 0.0) AS input_tokens,
                coalesce(shifted.output_tokens, 0.0) AS output_tokens
            FROM minute_grid
            LEFT JOIN shifted USING (minute_index)
            ORDER BY minute_grid.minute_index
            """,
            [window_start, window_start, window_end, total_minutes, window_start],
        ).fetchall()
    finally:
        connection.unregister("rotation_offsets_input")
    if len(rows) != total_minutes:
        raise RuntimeError("rotation did not return the complete observation-minute grid")
    return MinuteDemandVector(
        minute_starts=tuple(row[0] for row in rows),
        request_counts=tuple(int(row[1]) for row in rows),
        input_tokens=tuple(float(row[2]) for row in rows),
        output_tokens=tuple(float(row[3]) for row in rows),
    )


APPROVED_ROTATION_EXPERIMENTS = ("whole_day", "top10_fixed", "random_minute", "within_week")


def compute_account_rotation_draw(
    derivative_path: str,
    window_start: datetime,
    window_end: datetime,
    connection: object,
    *,
    summary: AccountMinuteDerivativeSummary,
    account_order: Sequence[str],
    top_input_accounts: Sequence[str],
    master_seed: int,
    draw_index: int,
    day_minutes: int = 1_440,
) -> tuple[RandomizationDraw, ...]:
    """Compute every approved experiment vector for exactly one draw.

    The result depends only on the derivative, window, account order, fixed
    top-ten set, ``master_seed``, and ``draw_index``.  It never depends on which
    other draws were computed earlier, so draws may be run, resumed, or
    recomputed in any order.
    """
    total_minutes = int((window_end - window_start).total_seconds() // 60)
    if total_minutes != day_minutes * 14:
        raise ValueError("the approved initial design requires exactly fourteen complete days")
    offsets = make_account_rotation_offsets(
        account_order,
        master_seed=master_seed,
        draw_index=draw_index,
        day_minutes=day_minutes,
        days=14,
    )
    records: list[RandomizationDraw] = []
    for experiment in APPROVED_ROTATION_EXPERIMENTS:
        vector = rotate_account_minute_derivative(
            derivative_path,
            window_start,
            window_end,
            offsets,
            experiment,
            connection,
            day_minutes=day_minutes,
            top_fixed_accounts=top_input_accounts if experiment == "top10_fixed" else (),
        )
        metrics = _vector_metrics(vector)
        if (
            metrics["request_count_total"] != summary.request_count
            or metrics["input_tokens_total"] != summary.input_tokens
            or metrics["output_tokens_total"] != summary.output_tokens
        ):
            raise RuntimeError(f"{experiment} draw {draw_index} failed global conservation")
        records.append(RandomizationDraw(experiment, draw_index, "full", vector, metrics))
        if experiment == "within_week":
            half = total_minutes // 2
            for period, start, end in (("first_half", 0, half), ("second_half", half, total_minutes)):
                half_vector = MinuteDemandVector(
                    minute_starts=vector.minute_starts[start:end],
                    request_counts=vector.request_counts[start:end],
                    input_tokens=vector.input_tokens[start:end],
                    output_tokens=vector.output_tokens[start:end],
                )
                records.append(RandomizationDraw(experiment, draw_index, period, half_vector, _vector_metrics(half_vector)))
    return tuple(records)


def run_account_rotation_draws(
    derivative_path: str,
    window_start: datetime,
    window_end: datetime,
    connection: object,
    *,
    master_seed: int,
    draw_count: int,
    day_minutes: int = 1_440,
) -> AccountRotationRun:
    """Run only the four approved initial sparse account-rotation experiments."""
    if draw_count <= 0:
        raise ValueError("draw_count must be positive")
    summary, account_order, top_input_accounts = summarize_account_minute_derivative(derivative_path, connection)
    records: list[RandomizationDraw] = []
    for draw_index in range(draw_count):
        records.extend(
            compute_account_rotation_draw(
                derivative_path,
                window_start,
                window_end,
                connection,
                summary=summary,
                account_order=account_order,
                top_input_accounts=top_input_accounts,
                master_seed=master_seed,
                draw_index=draw_index,
                day_minutes=day_minutes,
            )
        )
    return AccountRotationRun(
        derivative_summary=summary,
        top_input_accounts=top_input_accounts,
        account_order=account_order,
        draws=tuple(records),
        rng_name="Python random.Random (Mersenne Twister); SHA-256-derived per-draw named stream seeds",
        master_seed=master_seed,
        day_minutes=day_minutes,
        days=14,
    )
