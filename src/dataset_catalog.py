"""Metadata-only helpers for inspecting dataset repositories."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
import struct
from typing import Callable, Protocol, Sequence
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
