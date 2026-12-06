"""Budgeted, sequential, resumable footer-only inspection (Step 6 Gate A).

Reuses the validated reader :func:`src.dataset_catalog.read_remote_parquet_metadata`
(unchanged: 1 MiB footer cap; status 206 and exact ``Content-Range`` and
``Content-Length`` checked before any body byte is read) and
:func:`src.dataset_catalog.map_shard_row_groups`.  This module adds only the
transport the reader is given, plus durable provenance and a stop rule.

Accounting conventions
----------------------
* **Application request:** one logical HTTP request issued by this code — the
  single pinned-revision ``paths-info`` ``POST`` or one Parquet range ``GET`` to
  the pinned ``resolve`` URL.  Counted against ``max_application_requests``
  *before* it is sent.
* **Redirect hop:** a follow-up ``GET`` to a ``Location`` returned by a 3xx
  response.  Redirects are followed manually (never by urllib, which would read
  and discard the redirect body), at most ``max_redirect_hops_per_request`` per
  application request and ``max_redirect_hops_total`` overall, and only to
  ``allowed_redirect_hosts``.  Hops are counted separately from application
  requests.  Redirect bodies are never read.
* **Response-body bytes:** bytes actually returned by ``read()`` on final
  (non-redirect) responses.  The declared ``Content-Length`` is checked against
  the remaining budget before the body is read, and every ``read()`` is capped
  so the cumulative total can exceed the budget by at most one byte, after
  which the run stops.  Declared lengths are not treated as proof of transfer.
* **Network transfer** (headers, TLS, redirects, unrelated machine traffic) is
  not measured by this accounting; a machine-wide received-bytes counter is
  recorded for context only.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from src import round_discovery as rd
from src.dataset_catalog import (
    RemoteParquetMetadataError,
    map_shard_row_groups,
    read_remote_parquet_metadata,
)

REPOSITORY = Path(__file__).resolve().parents[1]
PLAN_VERSION = 1
FINGERPRINTED_FILES = (
    "src/round_discovery.py",
    "src/gate_a_inspection.py",
    "src/dataset_catalog.py",
    "scripts/inspect_trace_footers.py",
    "scripts/run_gate_a_round_discovery.py",
)


class GateAStop(RuntimeError):
    """A stop condition fired; the reason is recorded durably before raising."""

    kind = "stop"


class BudgetExceeded(GateAStop):
    kind = "budget"


class NetworkAnomaly(GateAStop):
    kind = "network_anomaly"


class MetadataAnomaly(GateAStop):
    kind = "metadata_anomaly"


class ReaderRejection(GateAStop):
    """The validated footer reader rejected a response or footer."""

    kind = "reader_rejection"


class PlanError(RuntimeError):
    pass


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(Path(path).read_bytes())


def canonical_json(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, indent=2, default=str).encode() + b"\n"


def code_fingerprints(root: Path = REPOSITORY) -> dict[str, str]:
    return {name: sha256_file(root / name) for name in FINGERPRINTED_FILES}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _atomic_write(path: Path, data: bytes) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def _redact(url: str) -> str:
    """Scheme, host and path only: signed CDN query strings are never persisted."""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}{parts.path}"


# ---------------------------------------------------------------------------
# Durable journal
# ---------------------------------------------------------------------------


class Journal:
    """Append-only JSON-lines journal, fsynced per event."""

    def __init__(self, path: Path):
        self.path = path

    def write(self, event: Mapping[str, Any]) -> None:
        line = json.dumps({"at": _now(), **event}, sort_keys=True, default=str) + "\n"
        with open(self.path, "a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

    def events(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        out = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                out.append(json.loads(line))
        return out


@dataclass
class Counters:
    application_requests: int = 0
    redirect_hops: int = 0
    body_bytes: int = 0
    incomplete_exchanges: int = 0

    @classmethod
    def from_journal(cls, events: Iterable[Mapping[str, Any]]) -> "Counters":
        """Rebuild cumulative usage; an exchange with no completion record is charged
        conservatively at its declared (or requested-range) size."""
        counters = cls()
        open_exchanges: dict[str, dict[str, Any]] = {}
        for event in events:
            kind = event.get("event")
            if kind == "request_started":
                counters.application_requests += 1
                open_exchanges[event["exchange_id"]] = {"charge": int(event.get("requested_length") or 0)}
            elif kind == "redirect_hop":
                counters.redirect_hops += 1
            elif kind == "response_headers":
                if event["exchange_id"] in open_exchanges and event.get("declared_length") is not None:
                    open_exchanges[event["exchange_id"]]["charge"] = int(event["declared_length"])
            elif kind in ("exchange_completed", "exchange_failed"):
                open_exchanges.pop(event["exchange_id"], None)
                counters.body_bytes += int(event.get("body_bytes_read", 0))
        for pending in open_exchanges.values():
            counters.incomplete_exchanges += 1
            counters.body_bytes += pending["charge"]
        return counters


# ---------------------------------------------------------------------------
# Budgeted transport
# ---------------------------------------------------------------------------


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D401
        return None  # surface 3xx as HTTPError without reading its body


def default_opener(timeout: float) -> Callable[[Request], Any]:
    opener = build_opener(_NoRedirect())

    def open_request(request: Request) -> Any:
        try:
            return opener.open(request, timeout=timeout)
        except HTTPError as error:  # 3xx/4xx/5xx surface here; body not read
            return error

    return open_request


@dataclass(frozen=True)
class Limits:
    max_body_bytes: int
    max_application_requests: int
    footer_review_bytes: int
    footer_cap_bytes: int
    paths_info_max_body_bytes: int
    max_redirect_hops_per_request: int
    max_redirect_hops_total: int
    allowed_request_hosts: tuple[str, ...]
    allowed_redirect_hosts: tuple[str, ...]
    http_timeout_seconds: float

    @classmethod
    def from_plan(cls, plan: Mapping[str, Any]) -> "Limits":
        limits = plan["limits"]
        return cls(
            max_body_bytes=int(limits["max_cumulative_response_body_bytes"]),
            max_application_requests=int(limits["max_application_requests"]),
            footer_review_bytes=int(limits["footer_review_bytes"]),
            footer_cap_bytes=int(limits["footer_cap_bytes"]),
            paths_info_max_body_bytes=int(limits["paths_info_max_body_bytes"]),
            max_redirect_hops_per_request=int(limits["max_redirect_hops_per_request"]),
            max_redirect_hops_total=int(limits["max_redirect_hops_total"]),
            allowed_request_hosts=tuple(limits["allowed_request_hosts"]),
            allowed_redirect_hosts=tuple(limits["allowed_redirect_hosts"]),
            http_timeout_seconds=float(limits["http_timeout_seconds"]),
        )


_RANGE = re.compile(r"^bytes=(\d+)-(\d+)$")


class _BudgetedResponse:
    def __init__(self, transport: "BudgetedTransport", response: Any, exchange_id: str, declared: int | None):
        self._t, self._r, self._id = transport, response, exchange_id
        self.status = getattr(response, "status", None) or response.getcode()
        self.headers = response.headers
        self.declared = declared
        self.body_bytes = 0
        self._closed = False
        self._logged = False  # exactly one terminal journal event per exchange

    def getcode(self) -> int:
        return self.status

    def read(self, n: int = -1) -> bytes:
        remaining = self._t.limits.max_body_bytes - self._t.counters.body_bytes
        request = remaining + 1 if n is None or n < 0 else min(n, remaining + 1)
        data = self._r.read(request) if request > 0 else b""
        self.body_bytes += len(data)
        self._t.counters.body_bytes += len(data)
        if self._t.counters.body_bytes > self._t.limits.max_body_bytes:
            self._logged = True
            self._t._fail(self._id, self.body_bytes, "cumulative response-body budget exceeded during read")
            raise BudgetExceeded("cumulative response-body budget exceeded during streaming read")
        return data

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._r.close()
            if not self._logged:
                self._logged = True
                self._t.journal.write({"event": "exchange_completed", "exchange_id": self._id,
                                       "body_bytes_read": self.body_bytes, "declared_length": self.declared})


class BudgetedTransport:
    """``urlopen``-compatible callable enforcing the Gate A network limits."""

    def __init__(self, limits: Limits, journal: Journal, counters: Counters,
                 open_request: Callable[[Request], Any] | None = None):
        self.limits = limits
        self.journal = journal
        self.counters = counters
        self.open_request = open_request or default_opener(limits.http_timeout_seconds)
        self._sequence = 0

    # -- helpers ---------------------------------------------------------
    def _fail(self, exchange_id: str, body_bytes: int, reason: str) -> None:
        self.journal.write({"event": "exchange_failed", "exchange_id": exchange_id,
                            "body_bytes_read": body_bytes, "reason": reason})

    def _host_ok(self, url: str, hosts: Sequence[str]) -> bool:
        parts = urlsplit(url)
        return parts.scheme == "https" and parts.hostname in hosts

    # -- entry point -----------------------------------------------------
    def __call__(self, request: Request, *args: Any, **kwargs: Any) -> Any:
        method = request.get_method()
        range_header = request.get_header("Range")
        kind = "parquet_range" if range_header else "paths_info"
        requested_length: int | None = None
        if range_header:
            match = _RANGE.match(range_header)
            if not match:
                raise NetworkAnomaly(f"unsupported Range header {range_header!r}")
            requested_length = int(match.group(2)) - int(match.group(1)) + 1
            if requested_length > self.limits.footer_review_bytes:
                raise MetadataAnomaly(
                    f"requested range of {requested_length} bytes exceeds the footer review threshold "
                    f"{self.limits.footer_review_bytes}; not sent"
                )
        if not self._host_ok(request.full_url, self.limits.allowed_request_hosts):
            raise NetworkAnomaly(f"request host not allowed: {_redact(request.full_url)}")
        if self.counters.application_requests + 1 > self.limits.max_application_requests:
            raise BudgetExceeded("application-request budget would be exceeded; request not sent")
        if requested_length is not None and self.counters.body_bytes + requested_length > self.limits.max_body_bytes:
            raise BudgetExceeded("requested range would exceed the cumulative body budget; request not sent")

        self._sequence += 1
        exchange_id = f"{os.getpid()}-{time.time_ns()}-{self._sequence}"
        self.counters.application_requests += 1
        self.journal.write({"event": "request_started", "exchange_id": exchange_id, "kind": kind,
                            "method": method, "url": _redact(request.full_url), "range": range_header,
                            "requested_length": requested_length})
        current, hops = request, 0
        while True:
            response = self.open_request(current)
            status = getattr(response, "status", None) or response.getcode()
            if status in (301, 302, 303, 307, 308):
                location = response.headers.get("Location")
                response.close()  # redirect body never read
                hops += 1
                self.counters.redirect_hops += 1
                self.journal.write({"event": "redirect_hop", "exchange_id": exchange_id, "status": status,
                                    "location": _redact(location or ""), "hop": hops})
                if kind != "parquet_range":
                    self._fail(exchange_id, 0, "unexpected redirect of metadata API request")
                    raise NetworkAnomaly("unexpected redirect of the paths-info request")
                if not location or not self._host_ok(location, self.limits.allowed_redirect_hosts):
                    self._fail(exchange_id, 0, "unexpected redirect destination")
                    raise NetworkAnomaly(f"unexpected redirect destination {_redact(location or '')}")
                if hops > self.limits.max_redirect_hops_per_request or self.counters.redirect_hops > self.limits.max_redirect_hops_total:
                    self._fail(exchange_id, 0, "redirect-hop limit exceeded")
                    raise BudgetExceeded("redirect-hop limit exceeded")
                current = Request(location, headers={"Range": range_header, "Accept-Encoding": "identity"})
                continue
            break

        declared_text = response.headers.get("Content-Length")
        declared = int(declared_text) if declared_text is not None and declared_text.isdigit() else None
        self.journal.write({"event": "response_headers", "exchange_id": exchange_id, "status": status,
                            "final_host": urlsplit(getattr(response, "url", None) or current.full_url).hostname,
                            "declared_length": declared, "content_range": response.headers.get("Content-Range"),
                            "redirect_hops": hops})
        if kind == "parquet_range":
            if status != 206:
                response.close()
                self._fail(exchange_id, 0, f"range read returned status {status} (full-file or error response); body not read")
                raise NetworkAnomaly(f"range read returned status {status}; body not read")
            if declared is None or declared != requested_length:
                response.close()
                self._fail(exchange_id, 0, "range response Content-Length absent or not equal to the requested range")
                raise NetworkAnomaly("incompatible range response length; body not read")
        else:
            if status != 200:
                response.close()
                self._fail(exchange_id, 0, f"paths-info returned status {status}")
                raise NetworkAnomaly(f"paths-info returned status {status}")
            if declared is not None and declared > self.limits.paths_info_max_body_bytes:
                response.close()
                self._fail(exchange_id, 0, "paths-info declared body above its limit")
                raise MetadataAnomaly("paths-info declared body above its limit; body not read")
        if declared is not None and self.counters.body_bytes + declared > self.limits.max_body_bytes:
            response.close()
            self._fail(exchange_id, 0, "declared body would exceed the cumulative budget")
            raise BudgetExceeded("declared response body would exceed the cumulative budget; body not read")
        return _BudgetedResponse(self, response, exchange_id, declared)


# ---------------------------------------------------------------------------
# Plan
# ---------------------------------------------------------------------------


def shard_path(index: int) -> str:
    return f"data/trace/train-{index:05d}-of-00045.parquet"


def load_anchor_row_groups(manifests: Sequence[Mapping[str, str]], root: Path = REPOSITORY) -> tuple[list[rd.RowGroup], dict[int, Mapping[str, Any]]]:
    """Row groups of previously inspected shards from hash-verified local manifests."""
    groups: list[rd.RowGroup] = []
    shards: dict[int, Mapping[str, Any]] = {}
    for entry in manifests:
        path = root / entry["path"]
        actual = sha256_file(path)
        if actual != entry["sha256"]:
            raise PlanError(f"local manifest {entry['path']} hash {actual} != {entry['sha256']}")
        for shard in json.loads(path.read_text())["shards"]:
            shards[int(shard["shard"])] = shard
            groups.extend(rd.row_groups_from_summaries(shard["shard"], shard["row_groups"]))
    return rd.ordered(groups), shards


def build_plan(*, repository: str, revision: str, shards: Sequence[int], anchor_manifests: Sequence[Mapping[str, str]],
               limits: Mapping[str, Any], target_rounds: Sequence[int], run_directory: str,
               root: Path = REPOSITORY) -> dict[str, Any]:
    anchor_groups, anchor_shards = load_anchor_row_groups(anchor_manifests, root)
    anomalies = rd.find_anomalies(anchor_groups)
    if anomalies:
        raise PlanError(f"anchor metadata has anomalies: {anomalies[:3]}")
    last_inspected = max(anchor_shards)
    planned = sorted(set(int(s) for s in shards))
    if planned != list(range(last_inspected + 1, planned[-1] + 1)):
        raise PlanError("planned shards must continue contiguously from the last inspected shard")
    anchor_last = anchor_groups[-1]
    footer_sizes = [int(s["footer_bytes"]) for s in anchor_shards.values()]
    max_footer = max(footer_sizes)
    expected = {
        "label": "ESTIMATE from previously observed footer sizes (not a guarantee)",
        "observed_footer_bytes_min": min(footer_sizes),
        "observed_footer_bytes_max": max_footer,
        "paths_info_body_bytes_estimate": 330 * len(planned),
        "parquet_body_bytes_if_all_shards": len(planned) * (8 + max_footer),
        "application_requests_if_all_shards": 1 + 2 * len(planned),
        "redirect_hops_if_all_shards": 2 * len(planned),
    }
    expected["total_body_bytes_if_all_shards"] = expected["paths_info_body_bytes_estimate"] + expected["parquet_body_bytes_if_all_shards"]
    schema = anchor_shards[last_inspected]["schema"]
    if any(s["schema"] != schema for s in anchor_shards.values()):
        raise PlanError("anchor shards have differing schemas")
    plan = {
        "plan_version": PLAN_VERSION,
        "gate": "Step 6 Gate A: footer-only rehash-round 3/4 boundary discovery",
        "dataset_repository": repository,
        "dataset_revision": revision,
        "paths_info_url": f"https://huggingface.co/api/datasets/{repository}/paths-info/{revision}",
        "resolve_url_template": f"https://huggingface.co/datasets/{repository}/resolve/{revision}/{{path}}",
        "shards_planned": planned,
        "inspection_order": "ascending; one shard at a time; stop rule evaluated after each shard",
        "target_rounds": list(target_rounds),
        "stop_rule": {
            "round_end_established": f"stop after the shard containing the first row group whose rehash_round minimum exceeds {max(target_rounds)}",
            "dataset_end": f"stop after shard {planned[-1]}",
            "anomalies": "stop on any metadata anomaly (missing statistics, null rounds, overlap, unordered minima, round decrease or skip, schema change), network anomaly or budget stop",
            "not_a_stop": f"a mixed row group with minimum <= {max(target_rounds)} and a higher maximum",
        },
        "limits": dict(limits),
        "expected_transfer": expected,
        "expected_schema": schema,
        "anchor": {
            "manifests": list(anchor_manifests),
            "inspected_shards": sorted(anchor_shards),
            "last_row_group": anchor_last.key,
            "last_row_group_started_at_max": anchor_last.started_at_max.isoformat(sep=" "),
            "last_row_group_round": [anchor_last.rehash_round_min, anchor_last.rehash_round_max],
            "anchor_anomalies": [],
        },
        "window_rule": {
            "complete_day": "a day [D, D+1) qualifies only inside a run of consecutive pure-round row groups (min = max = round, zero round nulls) whose first inclusive minimum <= D and last inclusive maximum >= D+1",
            "baseline_days": rd.BASELINE_DAYS,
            "window_days": rd.WINDOW_DAYS,
            "window_minutes": rd.WINDOW_MINUTES,
            "gap_review_seconds": rd.GAP_REVIEW_THRESHOLD.total_seconds(),
            "ranking_fields": list(rd.RANKING_FIELDS),
        },
        "run_directory": run_directory,
        "code_fingerprints": code_fingerprints(root),
    }
    if expected["total_body_bytes_if_all_shards"] > int(limits["max_cumulative_response_body_bytes"]):
        raise PlanError("expected body bytes for all shards exceed the approved budget")
    if expected["application_requests_if_all_shards"] > int(limits["max_application_requests"]):
        raise PlanError("expected application requests exceed the approved budget")
    if expected["redirect_hops_if_all_shards"] > int(limits["max_redirect_hops_total"]):
        raise PlanError("expected redirect hops exceed the redirect-hop limit")
    return plan


def load_locked_plan(path: Path, expected_sha256: str, root: Path = REPOSITORY) -> dict[str, Any]:
    data = Path(path).read_bytes()
    actual = sha256_bytes(data)
    if actual != expected_sha256:
        raise PlanError(f"plan SHA-256 {actual} != expected {expected_sha256}")
    plan = json.loads(data)
    if plan.get("plan_version") != PLAN_VERSION:
        raise PlanError("unsupported plan version")
    current = code_fingerprints(root)
    if plan["code_fingerprints"] != current:
        changed = sorted(k for k in current if plan["code_fingerprints"].get(k) != current[k])
        raise PlanError(f"code changed since the plan was locked: {changed}")
    load_anchor_row_groups(plan["anchor"]["manifests"], root)  # re-verifies anchor hashes
    return plan


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------


@dataclass
class RunPaths:
    root: Path

    def __post_init__(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        (self.root / "shards").mkdir(exist_ok=True)

    journal = property(lambda self: self.root / "http_journal.jsonl")
    events = property(lambda self: self.root / "events.jsonl")
    identity = property(lambda self: self.root / "run_identity.json")
    paths_info = property(lambda self: self.root / "paths_info.json")
    lock = property(lambda self: self.root / "run.lock")
    status = property(lambda self: self.root / "run_status.json")
    complete = property(lambda self: self.root / "COMPLETE.json")

    def shard(self, index: int) -> Path:
        return self.root / "shards" / f"shard_{index:02d}.json"


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def acquire_lock(paths: RunPaths) -> None:
    if paths.lock.exists():
        try:
            pid = int(json.loads(paths.lock.read_text())["pid"])
        except (ValueError, KeyError, json.JSONDecodeError):
            raise GateAStop("unreadable run lock; refusing to continue")
        if pid != os.getpid() and _pid_alive(pid):
            raise GateAStop(f"another Gate A process (pid {pid}) holds the run lock")
        Journal(paths.events).write({"event": "stale_lock_replaced", "previous_pid": pid})
        paths.lock.unlink()
    fd = os.open(paths.lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    with os.fdopen(fd, "w") as handle:
        json.dump({"pid": os.getpid(), "at": _now()}, handle)


def release_lock(paths: RunPaths) -> None:
    if paths.lock.exists():
        paths.lock.unlink()


def _verify_shard_record(paths: RunPaths, index: int) -> dict[str, Any] | None:
    path = paths.shard(index)
    if not path.exists():
        return None
    record = json.loads(path.read_text())
    payload = dict(record)
    digest = payload.pop("record_sha256")
    if sha256_bytes(canonical_json(payload)) != digest:
        raise GateAStop(f"shard record {path.name} failed its checksum")
    return record


def inspect_shard(index: int, size: int, plan: Mapping[str, Any], transport: BudgetedTransport) -> dict[str, Any]:
    path = shard_path(index)
    url = plan["resolve_url_template"].format(path=path)
    captured: dict[str, Any] = {}

    def reader(file_url: str, file_size: int, *, max_footer_bytes: int):
        result = read_remote_parquet_metadata(file_url, file_size, max_footer_bytes=max_footer_bytes, urlopen_fn=transport)
        captured["meta"] = result
        return result

    mapping = map_shard_row_groups(url, size, metadata_reader=reader, max_footer_bytes=int(plan["limits"]["footer_cap_bytes"]))
    meta = captured["meta"]
    md = meta.metadata
    return {
        "shard": index,
        "path": path,
        "file_size": size,
        "footer_bytes": meta.footer_bytes,
        "bytes_transferred_reader": meta.bytes_transferred,
        "num_rows": md.num_rows,
        "num_row_groups": md.num_row_groups,
        "created_by": md.created_by,
        "schema": str(md.schema.to_arrow_schema()),
        "timestamp_minima_are_ordered": mapping.timestamp_minima_are_ordered,
        "overlapping_timestamp_pairs": [list(p) for p in mapping.overlapping_timestamp_pairs],
        "pairs_missing_timestamp_statistics": [list(p) for p in mapping.pairs_missing_timestamp_statistics],
        "max_apparent_gap_seconds": max((g.duration.total_seconds() for g in mapping.apparent_timestamp_gaps), default=None),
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


def fetch_paths_info(plan: Mapping[str, Any], transport: BudgetedTransport) -> list[dict[str, Any]]:
    body = urlencode([("paths", shard_path(i)) for i in plan["shards_planned"]] + [("expand", "false")]).encode()
    request = Request(plan["paths_info_url"], data=body, method="POST",
                      headers={"Content-Type": "application/x-www-form-urlencoded", "Accept-Encoding": "identity"})
    response = transport(request)
    try:
        chunks = []
        while True:
            chunk = response.read(65_536)
            if not chunk:
                break
            chunks.append(chunk)
            if sum(map(len, chunks)) > int(plan["limits"]["paths_info_max_body_bytes"]):
                raise MetadataAnomaly("paths-info body above its limit")
    finally:
        response.close()
    info = json.loads(b"".join(chunks))
    if not isinstance(info, list):
        raise MetadataAnomaly("paths-info response is not a list")
    return info


def _stop(paths: RunPaths, kind: str, reason: str, counters: Counters) -> None:
    status = {"state": "stopped", "stop_kind": kind, "reason": reason, "counters": counters.__dict__, "at": _now()}
    _atomic_write(paths.status, canonical_json(status))
    Journal(paths.events).write({"event": "stopped", "stop_kind": kind, "reason": reason})


def run_gate_a(plan: Mapping[str, Any], plan_sha256: str, run_directory: Path, *,
               open_request: Callable[[Request], Any] | None = None, root: Path = REPOSITORY,
               received_bytes: Callable[[], int] | None = None,
               acknowledge_previous_stop: bool = False) -> dict[str, Any]:
    """Execute (or resume) the locked inspection plan.  Returns the final status.

    An interrupted session (no stop record) resumes from durable shard records.
    A session that *stopped* on a budget, network or metadata condition is never
    resumed automatically: ``acknowledge_previous_stop`` must be set explicitly
    after review, so no stop silently becomes a retry.
    """
    paths = RunPaths(Path(run_directory))
    events = Journal(paths.events)
    acquire_lock(paths)
    try:
        identity = {"plan_sha256": plan_sha256, "dataset_revision": plan["dataset_revision"],
                    "shards_planned": plan["shards_planned"], "code_fingerprints": plan["code_fingerprints"]}
        if paths.identity.exists():
            if json.loads(paths.identity.read_text()) != identity:
                raise GateAStop("run directory belongs to a different plan or code identity")
            events.write({"event": "session_resumed", "pid": os.getpid()})
        else:
            _atomic_write(paths.identity, canonical_json(identity))
            events.write({"event": "session_started", "pid": os.getpid()})
        if paths.complete.exists():
            return json.loads(paths.complete.read_text())
        if paths.status.exists():
            previous = json.loads(paths.status.read_text())
            if previous.get("state") == "stopped" and not acknowledge_previous_stop:
                raise GateAStop(f"previous session stopped ({previous.get('stop_kind')}: {previous.get('reason')}); review required before resuming")

        journal = Journal(paths.journal)
        counters = Counters.from_journal(journal.events())
        if counters.incomplete_exchanges:
            events.write({"event": "incomplete_exchanges_charged", "count": counters.incomplete_exchanges})
        transport = BudgetedTransport(Limits.from_plan(plan), journal, counters, open_request)
        machine_rx_start = received_bytes() if received_bytes else None
        anchor_groups, _ = load_anchor_row_groups(plan["anchor"]["manifests"], root)
        try:
            if paths.paths_info.exists():
                info = json.loads(paths.paths_info.read_text())
            else:
                info = fetch_paths_info(plan, transport)
                _atomic_write(paths.paths_info, canonical_json(info))
            sizes: dict[int, int] = {}
            for index in plan["shards_planned"]:
                entry = next((e for e in info if e.get("path") == shard_path(index)), None)
                if entry is None or entry.get("type", "file") != "file" or "size" not in entry:
                    raise MetadataAnomaly(f"planned shard {index} absent from paths-info at the pinned revision")
                sizes[index] = int(entry["size"])

            inspected: list[rd.RowGroup] = []
            stop_reason = None
            for index in plan["shards_planned"]:
                record = _verify_shard_record(paths, index)
                if record is None:
                    try:
                        record = inspect_shard(index, sizes[index], plan, transport)
                    except RemoteParquetMetadataError as error:
                        raise ReaderRejection(f"shard {index}: {error}") from error
                    record["lfs_sha256"] = ((next(e for e in info if e.get("path") == shard_path(index)).get("lfs")) or {}).get("oid")
                    record["record_sha256"] = sha256_bytes(canonical_json(record))
                    _atomic_write(paths.shard(index), canonical_json(record))
                    events.write({"event": "shard_inspected", "shard": index, "footer_bytes": record["footer_bytes"],
                                  "counters": counters.__dict__})
                if record["schema"] != plan["expected_schema"]:
                    raise MetadataAnomaly(f"shard {index} schema differs from the approved 12-field schema")
                inspected.extend(rd.row_groups_from_summaries(index, record["row_groups"]))
                anomalies = rd.find_anomalies(anchor_groups + inspected)
                if anomalies:
                    raise MetadataAnomaly("; ".join(f"{a.kind}: {a.detail} {a.row_groups}" for a in anomalies[:5]))
                ended = rd.round_ended(inspected, max(plan["target_rounds"]))
                if ended is not None:
                    stop_reason = f"round {max(plan['target_rounds'])} end established by {ended.key}"
                    break
            if stop_reason is None:
                stop_reason = f"final planned shard {plan['shards_planned'][-1]} inspected"
        except GateAStop as stop:
            _stop(paths, stop.kind, str(stop), counters)
            raise
        complete = {
            "state": "completed",
            "stop_reason": stop_reason,
            "shards_inspected": sorted(int(p.stem.split("_")[1]) for p in (paths.root / "shards").glob("shard_*.json")),
            "counters": counters.__dict__,
            "limits": plan["limits"],
            "machine_received_bytes_delta_context_only": (received_bytes() - machine_rx_start) if received_bytes else None,
            "completed_at": _now(),
        }
        _atomic_write(paths.status, canonical_json(complete))
        _atomic_write(paths.complete, canonical_json(complete))
        events.write({"event": "completed", "stop_reason": stop_reason})
        return complete
    finally:
        release_lock(paths)


def all_row_groups(plan: Mapping[str, Any], run_directory: Path, root: Path = REPOSITORY) -> list[rd.RowGroup]:
    paths = RunPaths(Path(run_directory))
    groups, _ = load_anchor_row_groups(plan["anchor"]["manifests"], root)
    for index in plan["shards_planned"]:
        record = _verify_shard_record(paths, index)
        if record is not None:
            groups.extend(rd.row_groups_from_summaries(index, record["row_groups"]))
    return rd.ordered(groups)


def analyze(plan: Mapping[str, Any], run_directory: Path, root: Path = REPOSITORY) -> dict[str, Any]:
    """Round observations and window selections from all available metadata (local only)."""
    groups = all_row_groups(plan, run_directory, root)
    anomalies = rd.find_anomalies(groups)
    observed_rounds = sorted({v for rg in groups for v in (rg.rehash_round_min, rg.rehash_round_max) if v is not None})
    result: dict[str, Any] = {
        "anomalies": [a.__dict__ for a in anomalies],
        "observed_round_values": observed_rounds,
        "last_inspected_row_group": groups[-1].key,
        "last_inspected_started_at_max": groups[-1].started_at_max.isoformat(sep=" "),
        "rounds": {str(r): rd.round_observation(groups, r) for r in observed_rounds},
        "windows": {},
    }
    if not anomalies:
        for r in plan["target_rounds"]:
            result["windows"][str(r)] = rd.select_window(groups, r)
    return result
