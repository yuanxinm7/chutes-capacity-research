"""Tests for metadata-only dataset catalog helpers."""

from pathlib import Path
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.dataset_catalog import (
    RemoteParquetMetadataError,
    list_dataset_files,
    read_remote_parquet_metadata,
)


class FakeDatasetApi:
    """Records metadata calls while returning a controlled filename list."""

    def __init__(self, filenames: list[str]) -> None:
        self.filenames = filenames
        self.calls: list[tuple[str, str]] = []

    def list_repo_files(self, *, repo_id: str, repo_type: str) -> list[str]:
        self.calls.append((repo_id, repo_type))
        return self.filenames


def test_list_dataset_files_requests_dataset_metadata_and_sorts_paths() -> None:
    api = FakeDatasetApi(["requests/day=02.parquet", "README.md", "requests/day=01.parquet"])

    result = list_dataset_files("harvardMadsys/chutes_metadata", api)

    assert result == ["README.md", "requests/day=01.parquet", "requests/day=02.parquet"]
    assert api.calls == [("harvardMadsys/chutes_metadata", "dataset")]


class FakeResponse:
    """A minimal streamed HTTP response with observable body reads."""

    def __init__(self, status: int, headers: dict[str, str], body: bytes) -> None:
        self.status = status
        self.headers = headers
        self.body = body
        self.position = 0
        self.read_calls = 0
        self.closed = False

    def getcode(self) -> int:
        return self.status

    def read(self, size: int = -1) -> bytes:
        self.read_calls += 1
        if size == -1:
            size = len(self.body) - self.position
        chunk = self.body[self.position : self.position + size]
        self.position += len(chunk)
        return chunk

    def close(self) -> None:
        self.closed = True


class FakeRangeServer:
    """Serves byte ranges from memory and records the requested ranges."""

    def __init__(self, payload: bytes) -> None:
        self.payload = payload
        self.requests: list[tuple[int, int]] = []
        self.responses: list[FakeResponse] = []

    def __call__(self, request: object) -> FakeResponse:
        range_header = request.get_header("Range")
        assert range_header is not None
        start_text, end_text = range_header.removeprefix("bytes=").split("-")
        start, end = int(start_text), int(end_text)
        self.requests.append((start, end))
        body = self.payload[start : end + 1]
        response = FakeResponse(
            206,
            {
                "Content-Range": f"bytes {start}-{end}/{len(self.payload)}",
                "Content-Length": str(len(body)),
            },
            body,
        )
        self.responses.append(response)
        return response


def make_parquet_bytes(tmp_path: Path) -> bytes:
    table = pa.table(
        {
            "started_at": pa.array([1, 2], type=pa.timestamp("us")),
            "rehash_round": pa.array([3, 4], type=pa.int32()),
        }
    )
    parquet_path = tmp_path / "sample.parquet"
    pq.write_table(table, parquet_path, compression="zstd")
    return parquet_path.read_bytes()


def test_read_remote_parquet_metadata_reads_only_trailer_and_footer(tmp_path: Path) -> None:
    payload = make_parquet_bytes(tmp_path)
    server = FakeRangeServer(payload)
    footer_bytes = struct.unpack("<I", payload[-8:-4])[0] + 8

    result = read_remote_parquet_metadata(
        "https://example.test/sample.parquet", len(payload), urlopen_fn=server
    )

    assert result.metadata.num_rows == 2
    assert result.metadata.schema.names == ["started_at", "rehash_round"]
    assert result.footer_bytes == footer_bytes
    assert result.bytes_transferred == 8 + footer_bytes
    assert server.requests == [(len(payload) - 8, len(payload) - 1), (len(payload) - footer_bytes, len(payload) - 1)]
    assert all(response.closed for response in server.responses)


def test_read_remote_parquet_metadata_rejects_footer_above_safety_limit(tmp_path: Path) -> None:
    payload = make_parquet_bytes(tmp_path)
    server = FakeRangeServer(payload)

    with pytest.raises(RemoteParquetMetadataError, match="safety limit"):
        read_remote_parquet_metadata(
            "https://example.test/sample.parquet",
            len(payload),
            max_footer_bytes=8,
            urlopen_fn=server,
        )

    assert len(server.requests) == 1


def test_read_remote_parquet_metadata_rejects_invalid_trailer() -> None:
    payload = b"x" * 32
    server = FakeRangeServer(payload)

    with pytest.raises(RemoteParquetMetadataError, match="Parquet trailer"):
        read_remote_parquet_metadata("https://example.test/not-parquet", len(payload), urlopen_fn=server)


def test_read_remote_parquet_metadata_rejects_footer_larger_than_file() -> None:
    payload = b"x" * 24 + struct.pack("<I", 100) + b"PAR1"
    server = FakeRangeServer(payload)

    with pytest.raises(RemoteParquetMetadataError, match="exceeds the total file size"):
        read_remote_parquet_metadata("https://example.test/invalid.parquet", len(payload), urlopen_fn=server)


def test_read_remote_parquet_metadata_rejects_ignored_range_before_reading_body() -> None:
    response = FakeResponse(200, {"Content-Length": "100"}, b"x" * 100)

    with pytest.raises(RemoteParquetMetadataError, match="did not return"):
        read_remote_parquet_metadata(
            "https://example.test/ignored-range.parquet",
            100,
            urlopen_fn=lambda request: response,
        )

    assert response.read_calls == 0
