"""Metadata-only helpers for inspecting dataset repositories."""

from dataclasses import dataclass
from datetime import datetime, timedelta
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
