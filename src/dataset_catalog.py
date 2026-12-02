"""Metadata-only helpers for inspecting dataset repositories."""

from typing import Protocol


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
