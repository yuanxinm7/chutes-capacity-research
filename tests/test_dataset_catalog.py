"""Tests for metadata-only dataset catalog helpers."""

from src.dataset_catalog import list_dataset_files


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
