"""Tests for metadata-only dataset catalog helpers."""

from datetime import datetime, timedelta
import math
from pathlib import Path
import struct

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.dataset_catalog import (
    aggregate_filtered_token_scenarios,
    aggregate_selected_model_account_minutes,
    AccountRotationOffsets,
    empirical_p99,
    make_account_rotation_offsets,
    RemoteParquetMetadataError,
    RemoteParquetMetadata,
    list_dataset_files,
    map_shard_row_groups,
    rank_busiest_minute_indices,
    rank_models_by_distinct_accounts,
    read_remote_parquet_metadata,
    rotate_account_minute_derivative,
    run_account_rotation_draws,
    summarize_account_minute_derivative,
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


def test_map_shard_row_groups_extracts_statistics_sizes_and_diagnostics(tmp_path: Path) -> None:
    table = pa.table(
        {
            "started_at": pa.array(
                [
                    datetime(1970, 1, 1, 0, 0, 0),
                    datetime(1970, 1, 1, 0, 0, 1),
                    datetime(1970, 1, 1, 0, 0, 3),
                    datetime(1970, 1, 1, 0, 0, 4),
                ],
                type=pa.timestamp("us"),
            ),
            "rehash_round": pa.array([1, 1, 1, 1], type=pa.int32()),
            "nullable_value": pa.array([1, None, 2, None], type=pa.int32()),
        }
    )
    parquet_path = tmp_path / "row-groups.parquet"
    pq.write_table(table, parquet_path, row_group_size=2, compression="zstd")
    metadata = pq.read_metadata(parquet_path)
    calls: list[tuple[str, int, int]] = []

    def metadata_reader(file_url: str, file_size: int, *, max_footer_bytes: int) -> RemoteParquetMetadata:
        calls.append((file_url, file_size, max_footer_bytes))
        return RemoteParquetMetadata(metadata=metadata, footer_bytes=0, bytes_transferred=0)

    result = map_shard_row_groups(
        "https://example.test/row-groups.parquet",
        parquet_path.stat().st_size,
        metadata_reader=metadata_reader,
    )

    assert calls == [("https://example.test/row-groups.parquet", parquet_path.stat().st_size, 1_048_576)]
    assert len(result.row_groups) == 2
    assert result.row_groups[0].num_rows == 2
    assert result.row_groups[0].started_at_min == datetime(1970, 1, 1, 0, 0, 0)
    assert result.row_groups[1].started_at_max == datetime(1970, 1, 1, 0, 0, 4)
    assert result.row_groups[0].rehash_round_min == 1
    assert result.row_groups[0].null_counts["nullable_value"] == 1
    assert result.row_groups[0].compressed_column_sizes["started_at"] > 0
    assert result.timestamp_minima_are_ordered is True
    assert result.overlapping_timestamp_pairs == ()
    assert len(result.apparent_timestamp_gaps) == 1
    assert result.apparent_timestamp_gaps[0].before_group == 0
    assert result.apparent_timestamp_gaps[0].after_group == 1
    assert result.apparent_timestamp_gaps[0].duration == timedelta(seconds=2)


def test_map_shard_row_groups_reports_missing_timestamp_statistics() -> None:
    class MissingStatisticsColumn:
        statistics = None
        total_compressed_size = 1

    class RowGroup:
        num_rows = 1
        num_columns = 2

        @staticmethod
        def column(index: int) -> MissingStatisticsColumn:
            return MissingStatisticsColumn()

    class Schema:
        names = ["started_at", "rehash_round"]

    class Metadata:
        schema = Schema()
        num_row_groups = 2

        @staticmethod
        def row_group(index: int) -> RowGroup:
            return RowGroup()

    def metadata_reader(file_url: str, file_size: int, *, max_footer_bytes: int) -> RemoteParquetMetadata:
        return RemoteParquetMetadata(metadata=Metadata(), footer_bytes=0, bytes_transferred=0)

    result = map_shard_row_groups(
        "https://example.test/missing-stats.parquet", 100, metadata_reader=metadata_reader
    )

    assert result.timestamp_minima_are_ordered is None
    assert result.pairs_missing_timestamp_statistics == ((0, 1),)


def test_rank_models_by_distinct_accounts_reconciles_quality_and_metadata(tmp_path: Path) -> None:
    window_start = datetime(1970, 1, 29)
    window_end = datetime(1970, 1, 30)
    shard_one = pa.table(
        {
            "chute_id": [
                "model_a", "model_a", "model_a", "model_a", "model_b", "model_tie_b",
                "model_tie_a", "model_unmatched", "model_duplicate", None, " ", "model_b",
                "model_a", "model_a", "model_no_valid",
            ],
            "user_id": [
                "account_1", "account_1", "account_2", None, "account_3", "account_4",
                "account_5", "account_6", "account_7", "account_8", "account_9", "account_3",
                "account_10", "account_11", "",
            ],
            "started_at": pa.array(
                [
                    window_start, window_start + timedelta(seconds=1),
                    window_start + timedelta(seconds=2), window_start + timedelta(seconds=3),
                    window_start + timedelta(seconds=4), window_start + timedelta(seconds=5),
                    window_start + timedelta(seconds=6), window_start + timedelta(seconds=7),
                    window_start + timedelta(seconds=8), window_start + timedelta(seconds=9),
                    window_start + timedelta(seconds=10), window_end,
                    window_start - timedelta(microseconds=1), window_start + timedelta(seconds=11),
                    window_start + timedelta(seconds=14),
                ],
                type=pa.timestamp("us"),
            ),
            "rehash_round": pa.array([1] * 13 + [2, 1], type=pa.int32()),
        }
    )
    shard_two = pa.table(
        {
            "chute_id": ["model_a", "model_b"],
            "user_id": ["account_1", ""],
            "started_at": pa.array(
                [window_start + timedelta(seconds=12), window_start + timedelta(seconds=13)],
                type=pa.timestamp("us"),
            ),
            "rehash_round": pa.array([1, 1], type=pa.int32()),
        }
    )
    metadata = pa.table(
        {
            "chute_id": [
                "model_a", "model_b", "model_tie_a", "model_tie_b", "model_duplicate",
                "model_duplicate", None,
            ],
            "name": [
                "Model A", "Model B", "Tie A", "Tie B", "Duplicate 1", "Duplicate 2", "Missing Key",
            ],
            "supported_gpus": ["H100", "A100", "H200", "H200", "B200", "B300", "Unknown"],
        }
    )
    shard_one_path = tmp_path / "shard-one.parquet"
    shard_two_path = tmp_path / "shard-two.parquet"
    metadata_path = tmp_path / "models.parquet"
    pq.write_table(shard_one, shard_one_path)
    pq.write_table(shard_two, shard_two_path)
    pq.write_table(metadata, metadata_path)

    result = rank_models_by_distinct_accounts(
        [str(shard_one_path), str(shard_two_path)],
        str(metadata_path),
        window_start,
        window_end,
        1,
        duckdb.connect(),
    )

    assert [row.chute_id for row in result.rows] == [
        "model_a", "model_b", "model_duplicate", "model_tie_a", "model_tie_b", "model_unmatched",
        "model_no_valid",
    ]
    model_a = result.rows[0]
    assert model_a.distinct_active_accounts == 2
    assert model_a.total_requests == 5
    assert model_a.valid_account_requests == 4
    assert model_a.invalid_account_requests == 1
    assert model_a.largest_single_account_valid_requests == 3
    assert model_a.largest_single_account_share == 0.75
    assert model_a.model_name == "Model A"
    assert model_a.supported_gpus == "H100"
    assert model_a.metadata_status == "matched"
    model_b = next(row for row in result.rows if row.chute_id == "model_b")
    assert model_b.total_requests == 2  # The record at window_end is excluded.

    duplicate_model = next(row for row in result.rows if row.chute_id == "model_duplicate")
    assert duplicate_model.metadata_status == "duplicate_metadata_key"
    assert duplicate_model.model_name is None
    assert duplicate_model.supported_gpus is None
    unmatched_model = next(row for row in result.rows if row.chute_id == "model_unmatched")
    assert unmatched_model.metadata_status == "unmatched"
    assert unmatched_model.model_name is None

    assert len(result.duplicate_metadata_keys) == 1
    assert result.duplicate_metadata_keys[0].chute_id == "model_duplicate"
    assert result.duplicate_metadata_keys[0].row_count == 2
    assert result.null_metadata_key_rows == 1
    no_valid_model = next(row for row in result.rows if row.chute_id == "model_no_valid")
    assert no_valid_model.distinct_active_accounts == 0
    assert no_valid_model.valid_account_requests == 0
    assert no_valid_model.invalid_account_requests == 1
    assert no_valid_model.largest_single_account_share == 0.0
    assert result.data_quality.total_requests == 14
    assert result.data_quality.valid_chute_requests == 12
    assert result.data_quality.valid_account_requests == 9
    assert result.data_quality.invalid_account_requests == 3
    assert result.data_quality.null_chute_id_requests == 1
    assert result.data_quality.blank_chute_id_requests == 1
    assert result.data_quality.reconciles is True

    restricted_result = rank_models_by_distinct_accounts(
        [str(shard_one_path), str(shard_two_path)],
        str(metadata_path),
        window_start,
        window_end,
        1,
        duckdb.connect(),
        source_window_start=window_start,
        source_window_end=window_start + timedelta(seconds=5),
    )
    assert [row.chute_id for row in restricted_result.rows] == ["model_a", "model_b"]
    assert restricted_result.data_quality.total_requests == 5


def test_aggregate_selected_model_account_minutes_preserves_sparse_tokens_and_audits(
    tmp_path: Path,
) -> None:
    window_start = datetime(1970, 1, 29)
    window_end = datetime(1970, 1, 30)
    target_chute = "selected-model"
    shard_one = pa.table(
        {
            "chute_id": [
                target_chute, target_chute, target_chute, target_chute, target_chute,
                target_chute, target_chute, target_chute, target_chute, target_chute,
            ],
            "user_id": ["account_a", "account_a", "account_a", "account_b", "account_b",
                        "account_b", "account_c", None, "", "account_a"],
            "started_at": pa.array(
                [
                    window_start + timedelta(seconds=1),
                    window_start + timedelta(seconds=50),
                    window_start + timedelta(minutes=1),
                    window_start + timedelta(seconds=10),
                    window_start + timedelta(minutes=1, seconds=5),
                    window_start + timedelta(minutes=1, seconds=40),
                    window_start + timedelta(minutes=2),
                    window_start + timedelta(minutes=3),
                    window_start + timedelta(minutes=3, seconds=1),
                    window_end,
                ],
                type=pa.timestamp("us"),
            ),
            "rehash_round": pa.array([1] * 10, type=pa.int32()),
            "it": pa.array([10.0, 3.0, 0.0, 7.0, 1.5, math.inf, 4.0, 10.0, None, 9.0], type=pa.float32()),
            "ot": pa.array([2.0, 1.0, 5.0, -1.0, None, 0.0, 0.0, 1.0, 0.0, 9.0], type=pa.float32()),
            "ct": pa.array([None, 4.0, 0.0, math.nan, 3.0, -2.0, None, 1.0, None, 9.0], type=pa.float32()),
        }
    )
    shard_two = pa.table(
        {
            "chute_id": ["other-model", target_chute],
            "user_id": ["account_a", "account_a"],
            "started_at": pa.array(
                [window_start + timedelta(minutes=4), window_start + timedelta(minutes=4)],
                type=pa.timestamp("us"),
            ),
            "rehash_round": pa.array([1, 2], type=pa.int32()),
            "it": pa.array([100.0, 100.0], type=pa.float32()),
            "ot": pa.array([100.0, 100.0], type=pa.float32()),
            "ct": pa.array([100.0, 100.0], type=pa.float32()),
        }
    )
    shard_one_path = tmp_path / "shard-one.parquet"
    shard_two_path = tmp_path / "shard-two.parquet"
    output_path = tmp_path / "account-minute.parquet"
    pq.write_table(shard_one, shard_one_path)
    pq.write_table(shard_two, shard_two_path)

    result = aggregate_selected_model_account_minutes(
        [str(shard_one_path), str(shard_two_path)],
        target_chute,
        window_start,
        window_end,
        1,
        output_path,
        duckdb.connect(),
    )

    assert result.output_path == output_path
    assert result.data_quality.total_requests == 9
    assert result.data_quality.valid_account_requests == 7
    assert result.data_quality.invalid_account_requests == 2
    assert result.data_quality.distinct_valid_accounts == 3
    assert result.data_quality.account_minute_rows == 5
    assert result.data_quality.reconciles is True

    rows = pq.read_table(output_path).to_pylist()
    by_key = {(row["user_id"], row["minute_start"]): row for row in rows}
    minute_zero = window_start
    minute_one = window_start + timedelta(minutes=1)
    minute_two = window_start + timedelta(minutes=2)
    assert set(by_key) == {
        ("account_a", minute_zero), ("account_a", minute_one),
        ("account_b", minute_zero), ("account_b", minute_one),
        ("account_c", minute_two),
    }
    account_a_zero = by_key[("account_a", minute_zero)]
    assert account_a_zero["chute_id"] == target_chute
    assert account_a_zero["rehash_round"] == 1
    assert account_a_zero["request_count"] == 2
    assert account_a_zero["it_tokens_sum"] == 13.0
    assert account_a_zero["ot_tokens_sum"] == 3.0
    assert account_a_zero["ct_tokens_sum"] == 4.0
    assert account_a_zero["ct_known_value_requests"] == 1
    assert account_a_zero["ct_missing_value_requests"] == 1
    assert account_a_zero["it_max_valid_request_tokens"] == 10.0
    assert account_a_zero["ot_max_valid_request_tokens"] == 2.0
    assert by_key[("account_a", minute_one)]["it_tokens_sum"] == 0.0
    assert by_key[("account_b", minute_zero)]["ot_tokens_sum"] == -1.0
    assert math.isnan(by_key[("account_b", minute_zero)]["ct_tokens_sum"])
    assert by_key[("account_b", minute_zero)]["ot_max_valid_request_tokens"] is None
    account_b_one = by_key[("account_b", minute_one)]
    assert account_b_one["request_count"] == 2
    assert math.isinf(account_b_one["it_tokens_sum"])
    assert account_b_one["ot_tokens_sum"] == 0.0
    assert account_b_one["ot_known_value_requests"] == 1
    assert account_b_one["ot_missing_value_requests"] == 1
    assert account_b_one["ct_tokens_sum"] == 1.0
    assert account_b_one["it_max_valid_request_tokens"] is None
    assert account_b_one["ot_max_valid_request_tokens"] == 0.0
    account_c_two = by_key[("account_c", minute_two)]
    assert account_c_two["ct_tokens_sum"] is None
    assert account_c_two["ct_known_value_requests"] == 0
    assert account_c_two["ct_missing_value_requests"] == 1

    input_audit = result.token_audits["it"]
    assert input_audit.null_values == 1
    assert input_audit.non_null_values == 8
    assert input_audit.non_finite_values == 1
    assert input_audit.non_integer_values == 1
    assert input_audit.zero_values == 1
    assert input_audit.maximum_finite_value == 10.0
    assert input_audit.maximum_finite_user_id == "account_a"
    assert input_audit.maximum_finite_minute == minute_zero
    output_audit = result.token_audits["ot"]
    assert output_audit.negative_values == 1
    assert output_audit.zero_values == 3
    cached_audit = result.token_audits["ct"]
    assert cached_audit.null_values == 3
    assert cached_audit.non_finite_values == 1
    assert cached_audit.negative_values == 1
    assert cached_audit.maximum_finite_value == 4.0
    assert cached_audit.maximum_finite_user_id == "account_a"
    assert cached_audit.maximum_finite_minute == minute_zero

    assert result.token_conservation["it"].meaningful is False
    assert result.token_conservation["it"].difference is None
    assert result.token_conservation["ct"].meaningful is False
    assert result.token_conservation["ot"].meaningful is True
    assert result.token_conservation["ot"].source_all_requests_sum == 8.0
    assert result.token_conservation["ot"].source_valid_account_sum == 7.0
    assert result.token_conservation["ot"].difference == pytest.approx(0.0)
    assert result.token_conservation["ot"].tolerance == pytest.approx(1e-9)
    assert result.token_conservation["ot"].excluded_invalid_account_sum == 1.0

    input_percentiles = result.request_size_percentiles["it"]
    assert input_percentiles.method == "approx_quantile"
    assert input_percentiles.p50 is not None
    assert input_percentiles.p99 is not None
    assert input_percentiles.p999 is not None
    assert 0.0 <= input_percentiles.p50 <= input_percentiles.p99 <= input_percentiles.p999 <= 10.0
    output_percentiles = result.request_size_percentiles["ot"]
    assert output_percentiles.method == "approx_quantile"
    assert output_percentiles.p50 is not None
    assert output_percentiles.p99 is not None
    assert output_percentiles.p999 is not None
    assert 0.0 <= output_percentiles.p50 <= output_percentiles.p99 <= output_percentiles.p999 <= 5.0


def test_aggregate_filtered_token_scenarios_applies_request_level_caps_and_preserves_offered_demand(
    tmp_path: Path,
) -> None:
    """Threshold, missingness, mixed-minute, conservation, and zero-minute coverage."""
    window_start = datetime(1970, 1, 29)
    window_end = window_start + timedelta(minutes=3)
    chute = "selected-model"
    source = pa.table(
        {
            "chute_id": [chute] * 9 + ["other-model"],
            "user_id": ["a", "a", "a", "a", "a", "a", "b", "b", "", "a"],
            "rehash_round": pa.array([1] * 10, type=pa.int32()),
            "started_at": pa.array(
                [
                    window_start + timedelta(seconds=1),       # exact 128k boundary
                    window_start + timedelta(seconds=2),       # exact 131072 boundary
                    window_start + timedelta(seconds=3),       # just above primary
                    window_start + timedelta(seconds=4),       # exact 256k boundary
                    window_start + timedelta(seconds=5),       # above every cap
                    window_start + timedelta(seconds=6),       # jointly missing tokens
                    window_start + timedelta(minutes=1),       # ordinary included request
                    window_start + timedelta(minutes=1, seconds=1),  # fractional input
                    window_start + timedelta(minutes=1, seconds=2),  # invalid account
                    window_start + timedelta(minutes=1),
                ],
                type=pa.timestamp("us"),
            ),
            "it": pa.array(
                [128000.0, 131072.0, 131073.0, 256000.0, 256001.0, None, 10.0, 1.5, 7.0, 100.0],
                type=pa.float32(),
            ),
            "ot": pa.array([1.0, 2.0, 3.0, 4.0, 5.0, None, 6.0, 7.0, 8.0, 1.0], type=pa.float32()),
            "ct": pa.array([None] * 10, type=pa.float32()),
        }
    )
    source_path = tmp_path / "source.parquet"
    pq.write_table(source, source_path)
    scenarios = {
        "primary_cap_131072": 131072,
        "sensitivity_cap_128000": 128000,
        "sensitivity_cap_163840": 163840,
        "sensitivity_cap_256000": 256000,
        "no_cap_reference": None,
    }

    result = aggregate_filtered_token_scenarios(
        str(source_path),
        chute,
        window_start,
        window_end,
        1,
        scenarios,
        tmp_path / "derivatives",
        duckdb.connect(),
    )

    # Offered demand preserves the six jointly-valid source rows, one jointly
    # missing row, one fractional-token row, and one blank-account row.
    assert result.source_metrics["offered_requests"] == 9
    assert result.source_metrics["valid_account_offered_requests"] == 8
    assert result.source_metrics["invalid_account_offered_requests"] == 1
    assert result.source_metrics["both_it_ot_missing_requests"] == 1
    assert result.source_metrics["it_only_missing_requests"] == 0
    assert result.source_metrics["ot_only_missing_requests"] == 0
    assert result.source_metrics["ct_missing_requests"] == 9
    offered_rows = pq.read_table(result.offered_demand_path).to_pylist()
    assert sum(row["offered_request_count"] for row in offered_rows) == 8

    by_scenario = {item.scenario_id: item for item in result.scenarios}
    expected_included = {
        "primary_cap_131072": 3,
        "sensitivity_cap_128000": 2,
        "sensitivity_cap_163840": 4,
        "sensitivity_cap_256000": 5,
        "no_cap_reference": 6,
    }
    for scenario_id, expected in expected_included.items():
        metrics = by_scenario[scenario_id].metrics
        assert metrics["included_requests"] == expected
        assert metrics["derived_included_requests"] == expected
        assert metrics["total_requests"] == 9
        assert metrics["included_requests"] + metrics["excluded_requests"] == 9
        assert metrics["missing_it_or_ot_requests"] == 1
        assert metrics["non_integer_it_or_ot_requests"] == 1
        assert metrics["invalid_account_requests"] == 1
        assert metrics["it_conservation_difference"] == pytest.approx(0.0)
        assert metrics["ot_conservation_difference"] == pytest.approx(0.0)
        assert metrics["derived_ct_known_requests"] == 0
        assert metrics["derived_ct_missing_requests"] == expected
        assert metrics["all_null_ct_account_minutes"] == metrics["account_minute_rows"]
        assert len(metrics["top_one_percent_request_count_minutes"]) == 1
        assert by_scenario[scenario_id].output_path.is_file()

    primary = by_scenario["primary_cap_131072"]
    assert primary.metrics["input_above_cap_requests"] == 3
    primary_rows = pq.read_table(primary.output_path).to_pylist()
    primary_a_minute = next(row for row in primary_rows if row["user_id"] == "a")
    # The three cap-excluded/missing records in account a's minute do not erase
    # the two individually valid boundary requests in that same minute.
    assert primary_a_minute["request_count"] == 2
    assert primary_a_minute["it_tokens_sum"] == 259072.0
    assert primary_a_minute["ot_tokens_sum"] == 3.0
    assert primary_a_minute["ct_tokens_sum"] is None
    assert primary_a_minute["it_max_valid_request_tokens"] == 131072.0

    assert by_scenario["sensitivity_cap_128000"].metrics["input_above_cap_requests"] == 4
    assert by_scenario["sensitivity_cap_163840"].metrics["input_above_cap_requests"] == 2
    assert by_scenario["sensitivity_cap_256000"].metrics["input_above_cap_requests"] == 1
    assert by_scenario["no_cap_reference"].metrics["input_above_cap_requests"] == 0
    assert by_scenario["no_cap_reference"].metrics["minute_ranking_comparison"]["it_tokens"]["top_one_percent_overlap_minutes"] == 1


def _write_account_minute_derivative(
    path: Path,
    window_start: datetime,
    rows: list[tuple[str, int, int, int, int]],
) -> None:
    """Write a tiny sparse derivative: user, minute index, requests, input, output."""
    pq.write_table(
        pa.table(
            {
                "user_id": pa.array([row[0] for row in rows], type=pa.string()),
                "minute_start": pa.array(
                    [window_start + timedelta(minutes=row[1]) for row in rows], type=pa.timestamp("us")
                ),
                "request_count": pa.array([row[2] for row in rows], type=pa.int64()),
                "it_tokens_sum": pa.array([float(row[3]) for row in rows], type=pa.float64()),
                "ot_tokens_sum": pa.array([float(row[4]) for row in rows], type=pa.float64()),
            }
        ),
        path,
    )


def test_circular_rotation_hand_checkable_toy_moves_workload_together_and_wraps(tmp_path: Path) -> None:
    """The approved 3-account/10-minute toy is exact, sparse, and hand-checkable."""
    start = datetime(1970, 1, 29)
    source = tmp_path / "toy.parquet"
    _write_account_minute_derivative(
        source,
        start,
        [
            ("a", 0, 1, 10, 1),
            ("a", 1, 1, 20, 2),
            ("b", 5, 2, 7, 4),
            ("b", 6, 1, 3, 1),
            ("c", 3, 1, 5, 0),
            ("c", 9, 1, 11, 3),  # Explicit five-minute wraparound check.
        ],
    )
    offsets = (
        AccountRotationOffsets("a", 5, 0, 0, 0),
        AccountRotationOffsets("b", 0, 0, 0, 0),
        AccountRotationOffsets("c", 5, 0, 0, 0),
    )
    vector = rotate_account_minute_derivative(
        str(source), start, start + timedelta(minutes=10), offsets, "whole_day", duckdb.connect(), day_minutes=5
    )

    # Original input [10,20,0,5,0,7,3,0,0,11] becomes the expected
    # hand-checkable vector, with c's minute-9 value wrapping to minute 4.
    assert vector.input_tokens == (0.0, 0.0, 0.0, 0.0, 11.0, 17.0, 23.0, 0.0, 5.0, 0.0)
    assert vector.output_tokens == (0.0, 0.0, 0.0, 0.0, 3.0, 5.0, 3.0, 0.0, 0.0, 0.0)
    assert vector.request_counts == (0, 0, 0, 0, 1, 3, 2, 0, 1, 0)
    assert vector.request_counts[0] == vector.request_counts[1] == vector.request_counts[2] == 0
    assert sum(vector.input_tokens) == 56.0
    assert sum(vector.output_tokens) == 11.0
    assert sum(vector.request_counts) == 7

    # A minute rotation is the coupled whole-day shift plus an independent
    # within-day term, so request count and both token types remain together.
    minute_offsets = (
        AccountRotationOffsets("a", 5, 1, 0, 0),
        AccountRotationOffsets("b", 0, 2, 0, 0),
        AccountRotationOffsets("c", 5, 0, 0, 0),
    )
    minute_vector = rotate_account_minute_derivative(
        str(source), start, start + timedelta(minutes=10), minute_offsets, "random_minute", duckdb.connect(), day_minutes=5
    )
    assert sum(minute_vector.input_tokens) == 56.0
    assert sum(minute_vector.output_tokens) == 11.0
    assert sum(minute_vector.request_counts) == 7


def test_within_week_rotation_preserves_halves_and_top_fixed_uses_matched_primary_offsets(tmp_path: Path) -> None:
    start = datetime(1970, 1, 29)
    source = tmp_path / "four-day.parquet"
    _write_account_minute_derivative(
        source,
        start,
        [
            ("large", 0, 1, 100, 10),
            ("large", 6, 1, 200, 20),
            ("small", 1, 1, 3, 1),
            ("small", 5, 1, 4, 2),
        ],
    )
    offsets = (
        AccountRotationOffsets("large", 2, 0, 2, 0),
        AccountRotationOffsets("small", 2, 0, 0, 2),
    )
    whole = rotate_account_minute_derivative(
        str(source), start, start + timedelta(minutes=8), offsets, "whole_day", duckdb.connect(), day_minutes=2
    )
    fixed = rotate_account_minute_derivative(
        str(source), start, start + timedelta(minutes=8), offsets, "top10_fixed", duckdb.connect(), day_minutes=2,
        top_fixed_accounts=("large",),
    )
    within = rotate_account_minute_derivative(
        str(source), start, start + timedelta(minutes=8), offsets, "within_week", duckdb.connect(), day_minutes=2
    )

    # The top account remains at its original positions only in the fixed run;
    # small uses the same +2 primary offset in both whole and fixed variants.
    assert whole.input_tokens[2] == 100.0
    assert fixed.input_tokens[0] == 100.0
    assert fixed.input_tokens[3] == 3.0
    assert sum(fixed.input_tokens) == sum(whole.input_tokens) == 307.0
    # Half-specific rotations cannot move any workload between [0,4) and [4,8).
    assert sum(within.input_tokens[:4]) == 103.0
    assert sum(within.input_tokens[4:]) == 204.0
    assert sum(within.output_tokens[:4]) == 11.0
    assert sum(within.output_tokens[4:]) == 22.0
    # Each account preserves its own weekly-half totals even when its two
    # independently assigned half offsets differ from the other account's.
    for account, expected in ((offsets[0], (100.0, 200.0)), (offsets[1], (3.0, 4.0))):
        account_vector = rotate_account_minute_derivative(
            str(source), start, start + timedelta(minutes=8), (account,), "within_week", duckdb.connect(), day_minutes=2
        )
        assert (sum(account_vector.input_tokens[:4]), sum(account_vector.input_tokens[4:])) == expected


def test_rotation_draws_are_reproducible_conserve_totals_and_use_exact_p99_ties(tmp_path: Path) -> None:
    start = datetime(1970, 1, 29)
    source = tmp_path / "fourteen-day.parquet"
    rows: list[tuple[str, int, int, int, int]] = []
    for account_index in range(11):
        # Values below 2**53 check exact integer-valued double aggregation.
        rows.extend(
            [
                (f"u{account_index:02d}", account_index % 28, 1, 4_000_000_000_000 + account_index, account_index),
                (f"u{account_index:02d}", 14 + account_index % 14, 2, 10 + account_index, 20 + account_index),
            ]
        )
    _write_account_minute_derivative(source, start, rows)
    first = run_account_rotation_draws(
        str(source), start, start + timedelta(minutes=28), duckdb.connect(), master_seed=8675309, draw_count=2, day_minutes=2
    )
    second = run_account_rotation_draws(
        str(source), start, start + timedelta(minutes=28), duckdb.connect(), master_seed=8675309, draw_count=2, day_minutes=2
    )
    assert first == second
    assert first.derivative_summary.distinct_accounts == 11
    assert len(first.top_input_accounts) == 10
    # Four full draws plus first/second-half vectors for each within-week draw.
    assert len(first.draws) == 12
    for draw in first.draws:
        if draw.period == "full":
            assert draw.metrics["request_count_total"] == first.derivative_summary.request_count
            assert draw.metrics["input_tokens_total"] == first.derivative_summary.input_tokens
            assert draw.metrics["output_tokens_total"] == first.derivative_summary.output_tokens

    # Exact inverse-CDF p99 permits at most 201 / 100 strict exceedances,
    # respectively, including when the order statistic is tied.
    full = [0] * 19_959 + [1] * 201
    half = [0] * 9_980 + [1] * 100
    assert empirical_p99(full) == 0.0
    assert sum(value > empirical_p99(full) for value in full) == 201
    assert empirical_p99(half) == 0.0
    assert sum(value > empirical_p99(half) for value in half) == 100
    assert rank_busiest_minute_indices([5, 7, 7, 5]) == (1, 2, 0, 3)

    offsets = make_account_rotation_offsets(first.account_order, master_seed=8675309, draw_index=0, day_minutes=2)
    assert len(offsets) == 11
    assert all(0 <= item.whole_day_offset_minutes < 28 and item.whole_day_offset_minutes % 2 == 0 for item in offsets)
    assert all(0 <= item.within_day_offset_minutes < 2 for item in offsets)
    assert all(0 <= item.first_half_offset_minutes < 14 and item.first_half_offset_minutes % 2 == 0 for item in offsets)
