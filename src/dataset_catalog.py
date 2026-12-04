"""Metadata-only helpers for inspecting dataset repositories."""

from dataclasses import dataclass
import re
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
