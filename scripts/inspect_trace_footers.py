"""Metadata-only Parquet footer inspection for Chutes trace shards.

Used for Step 4 Gate A (shards 2-6) and Gate A2 (shards 7-10/11); each run
requires prior user approval for the exact shard set.  Reads repository path
metadata (sizes) for the requested shards via the Hugging Face
paths-info API, then each shard's Parquet trailer+footer via the existing capped
reader ``read_remote_parquet_metadata`` (1 MiB cap, 206/Content-Range validated
before any body is read).  No row-group data pages are requested.  Every HTTP
request is logged.  Output: one JSON manifest (Git-excluded).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))
from src.dataset_catalog import map_shard_row_groups, read_remote_parquet_metadata  # noqa: E402

REPO = "harvardMadsys/chutes_metadata"
REVISION = "85722e694bf7bb8a5a5ccdf70424fa5998372467"
CAP = 1_048_576

http_log: list[dict] = []


class LoggedResponse:
    """Wrap a response so body bytes actually read are counted."""

    def __init__(self, response, entry):
        self._r, self._e = response, entry
        self.status = getattr(response, "status", response.getcode())
        self.headers = response.headers

    def getcode(self):
        return self.status

    def read(self, n=-1):
        data = self._r.read(n)
        self._e["body_bytes_read"] += len(data)
        return data

    def close(self):
        self._r.close()


def logged_urlopen(request, *args, **kwargs):
    entry = {
        "time_utc": datetime.now(timezone.utc).isoformat(),
        "method": request.get_method(),
        "url": request.full_url,
        "range": request.headers.get("Range"),
        "body_bytes_read": 0,
    }
    http_log.append(entry)
    response = urlopen(request, *args, timeout=60, **kwargs)
    entry.update(
        status=getattr(response, "status", response.getcode()),
        final_url_host=response.geturl().split("/")[2],
        content_length=response.headers.get("Content-Length"),
        content_range=response.headers.get("Content-Range"),
    )
    return LoggedResponse(response, entry)


def shard_path(i: int) -> str:
    return f"data/trace/train-{i:05d}-of-00045.parquet"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shards", type=int, nargs="+", required=True)
    parser.add_argument("--output", type=Path, required=True, help="Git-excluded outputs/*.json path")
    parser.add_argument("--confirm-approved-metadata-access", action="store_true")
    args = parser.parse_args(argv)
    if not args.confirm_approved_metadata_access:
        parser.error("refusing remote metadata access without --confirm-approved-metadata-access")
    SHARDS = sorted(set(args.shards))
    if not all(0 <= i < 45 for i in SHARDS):
        parser.error("shard indices must be in 0..44")
    OUTPUT = args.output.resolve()
    if OUTPUT.parent != (WORKSPACE / "outputs").resolve() or OUTPUT.suffix != ".json":
        parser.error("output must be a .json file directly under outputs/ (Git-excluded)")
    if OUTPUT.exists():
        raise SystemExit(f"refusing to overwrite {OUTPUT}")
    started = time.time()
    # 1. Path metadata (sizes) in one POST; JSON only.
    body = urlencode([("paths", shard_path(i)) for i in SHARDS] + [("expand", "false")]).encode()
    request = Request(
        f"https://huggingface.co/api/datasets/{REPO}/paths-info/{REVISION}",
        data=body,
        headers={"Content-Type": "application/x-www-form-urlencoded", "Accept-Encoding": "identity"},
        method="POST",
    )
    response = logged_urlopen(request)
    info = json.loads(response.read())
    response.close()
    sizes = {item["path"]: int(item["size"]) for item in info}
    lfs = {item["path"]: item.get("lfs") for item in info}

    shards = []
    for i in SHARDS:
        path = shard_path(i)
        url = f"https://huggingface.co/datasets/{REPO}/resolve/{REVISION}/{path}"
        before = len(http_log)
        captured = {}

        def reader(file_url, file_size, *, max_footer_bytes):
            result = read_remote_parquet_metadata(
                file_url, file_size, max_footer_bytes=max_footer_bytes, urlopen_fn=logged_urlopen
            )
            captured["meta"] = result
            return result

        mapping = map_shard_row_groups(url, sizes[path], metadata_reader=reader, max_footer_bytes=CAP)
        meta = captured["meta"]
        md = meta.metadata
        shards.append(
            {
                "shard": i,
                "path": path,
                "file_size": sizes[path],
                "lfs_sha256": (lfs[path] or {}).get("oid"),
                "footer_bytes": meta.footer_bytes,
                "bytes_transferred_reader": meta.bytes_transferred,
                "num_rows": md.num_rows,
                "num_row_groups": md.num_row_groups,
                "created_by": md.created_by,
                "schema": str(md.schema.to_arrow_schema()),
                "timestamp_minima_are_ordered": mapping.timestamp_minima_are_ordered,
                "overlapping_timestamp_pairs": mapping.overlapping_timestamp_pairs,
                "pairs_missing_timestamp_statistics": mapping.pairs_missing_timestamp_statistics,
                "max_apparent_gap_seconds": max((g.duration.total_seconds() for g in mapping.apparent_timestamp_gaps), default=None),
                "http_entries": list(range(before, len(http_log))),
                "row_groups": [
                    {
                        "index": rg.index,
                        "num_rows": rg.num_rows,
                        "started_at_min": rg.started_at_min.isoformat(sep=" ") if rg.started_at_min else None,
                        "started_at_max": rg.started_at_max.isoformat(sep=" ") if rg.started_at_max else None,
                        "rehash_round_min": rg.rehash_round_min,
                        "rehash_round_max": rg.rehash_round_max,
                        "null_counts": rg.null_counts,
                        "compressed_column_sizes": rg.compressed_column_sizes,
                    }
                    for rg in mapping.row_groups
                ],
            }
        )
    script = Path(__file__).read_bytes()
    manifest = {
        "gate": "metadata-only footer inspection",
        "shards_requested": SHARDS,
        "dataset_repository": REPO,
        "dataset_revision": REVISION,
        "footer_cap_bytes": CAP,
        "elapsed_seconds": time.time() - started,
        "script_sha256": hashlib.sha256(script).hexdigest(),
        "script_source": script.decode(),
        "paths_info_response": info,
        "http_log": http_log,
        "http_body_bytes_total": sum(e["body_bytes_read"] for e in http_log),
        "shards": shards,
    }
    OUTPUT.write_text(json.dumps(manifest, indent=2, sort_keys=True, default=str))
    print(json.dumps({"ok": True, "requests": len(http_log), "body_bytes": manifest["http_body_bytes_total"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
