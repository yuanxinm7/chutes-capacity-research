"""Metadata-only helpers for inspecting dataset repositories."""

from dataclasses import dataclass
from datetime import datetime, timedelta
import struct
from typing import Callable, Protocol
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
