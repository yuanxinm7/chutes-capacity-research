"""Single-process, checkpointed, resumable runner for the approved rotations.

This module replaces the earlier multiprocessing supervisor/worker pattern for
the Step 3 account-rotation experiments.  It does not change the methodology:
every draw is produced by :func:`src.dataset_catalog.compute_account_rotation_draw`,
which uses the approved experiments, offset distributions, matched draws,
fixed top-ten accounts, joint request/input/output movement, and exact p99.

Durability design
-----------------
* Results never travel through a queue, pipe, or stdout.  Each draw is written
  into a private temporary directory, read back, and validated.  The completion
  marker ``COMPLETE.json`` is written only after that validation succeeds, and
  the directory is then atomically renamed to ``draws/draw_NNNNNN``.
* On resume, a draw counts as complete only if its marker matches the run
  identity, every listed file matches its recorded size and SHA-256, the
  Parquet schemas match exactly, and the statistics recomputed from the read
  vectors equal the stored statistics, with exact conservation.  File
  existence alone is never treated as completion.
* A run identity (derivative checksum and summary, window, seed
  configuration, account order, top-ten set, experiment and schema
  definitions, library versions, and an implementation fingerprint) is
  written once.  Any later session with a different identity is rejected.
* Status, heartbeat, events, failure reports, and crash tracebacks are
  written to local files so they survive the loss of any controlling terminal
  or execution harness.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import errno
import faulthandler
import fcntl
import hashlib
import inspect
import json
import os
from pathlib import Path
import platform
import resource
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
from typing import Any, Callable, Iterable, Sequence
import uuid

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from src import dataset_catalog as catalog


RUNNER_FORMAT_VERSION = 1
DRAW_DIRECTORY_PREFIX = "draw_"
TEMPORARY_DRAW_PREFIX = ".draw_"
VECTOR_FILE = "vectors.parquet"
STATISTICS_FILE = "statistics.parquet"
DIAGNOSTICS_FILE = "diagnostics.json"
DRAW_MARKER_FILE = "COMPLETE.json"
DRAW_FILES = (VECTOR_FILE, STATISTICS_FILE, DIAGNOSTICS_FILE)

VECTOR_SCHEMA = pa.schema(
    [
        pa.field("experiment", pa.string()),
        pa.field("draw_index", pa.int32()),
        pa.field("period", pa.string()),
        pa.field("minute_start", pa.timestamp("us")),
        pa.field("request_count", pa.int64()),
        pa.field("it_tokens_sum", pa.float64()),
        pa.field("ot_tokens_sum", pa.float64()),
    ]
)
_INTEGER_METRICS = {"minutes", "request_count_total", "request_count_max"}
METRIC_FIELDS = (
    "input_tokens_max",
    "input_tokens_p99",
    "input_tokens_total",
    "minutes",
    "output_tokens_max",
    "output_tokens_p99",
    "output_tokens_total",
    "request_count_max",
    "request_count_p99",
    "request_count_total",
)
STATISTICS_SCHEMA = pa.schema(
    [
        pa.field("experiment", pa.string()),
        pa.field("draw_index", pa.int32()),
        pa.field("period", pa.string()),
    ]
    + [pa.field(name, pa.int64() if name in _INTEGER_METRICS else pa.float64()) for name in METRIC_FIELDS]
)
# Order in which compute_account_rotation_draw emits records for one draw.
EXPECTED_DRAW_PERIODS = (
    ("whole_day", "full"),
    ("top10_fixed", "full"),
    ("random_minute", "full"),
    ("within_week", "full"),
    ("within_week", "first_half"),
    ("within_week", "second_half"),
)
P99_DEFINITION = "ascending order statistic x_(ceil(0.99 * n)), 1-indexed; n includes zero-workload minutes"
OFFSET_DISTRIBUTIONS = {
    "whole_day": "Uniform integer {0,...,13} * day_minutes, including zero",
    "top10_fixed": "whole_day offsets reused; fixed real-primary top ten by input tokens at offset zero",
    "random_minute": "whole_day offset plus independent Uniform integer {0,...,day_minutes-1}",
    "within_week": "independent Uniform integer {0,...,6} * day_minutes within each half; no movement between halves",
}
RNG_DESCRIPTION = (
    "Python random.Random (Mersenne Twister); per-draw named streams seeded from "
    "SHA-256(master_seed|draw_index|stream_label); accounts in ascending user_id order"
)


class IncompatibleRunError(RuntimeError):
    """A run directory belongs to a different configuration and must not be combined."""


class CheckpointValidationError(RuntimeError):
    """A draw checkpoint is incomplete or corrupted and cannot count as complete."""


class RunLockedError(RuntimeError):
    """Another live session already holds the run directory lock."""


class TerminationRequested(SystemExit):
    """Raised from a SIGTERM/SIGHUP handler so the failure can be recorded."""


FaultHook = Callable[[str, int], None]


@dataclass(frozen=True)
class RunnerConfig:
    """Methodological inputs plus execution settings for one run directory."""

    derivative_path: Path
    window_start: datetime
    window_end: datetime
    master_seed: int
    expected_derivative_sha256: str | None = None
    day_minutes: int = 1_440
    duckdb_threads: int = 1
    duckdb_memory_limit: str = "2GB"
    duckdb_max_temp_directory_size: str = "30GB"
    sample_interval_seconds: float = 1.0
    heartbeat_interval_seconds: float = 5.0
    # Hard in-process watchdog: faulthandler dumps all thread tracebacks to the
    # crash log and calls _exit(1) if one draw exceeds this many seconds.
    per_draw_hard_timeout_seconds: float | None = None
    # Soft deadline: checked only *between* draws; it cannot stop a stuck draw.
    run_deadline_seconds: float | None = None
    crash_diagnostics: bool = True
    install_signal_handlers: bool = True
    # Optional resource safeguards (all None for the round-1 runs, whose behavior is unchanged).
    # rss_review_bytes: stop cleanly (resumable) after a draw whose RSS exceeded it.
    # rss_hard_stop_bytes: interrupt the running DuckDB query and stop (resumable).
    # preflight: called before every draw; returns (recorded state, failures); failures stop cleanly.
    # pressure_reader: polled by the sampler; a critical level interrupts like the hard stop.
    rss_review_bytes: int | None = None
    rss_hard_stop_bytes: int | None = None
    preflight: Callable[[], tuple[dict[str, Any], list[str]]] | None = None
    pressure_reader: Callable[[], int | None] | None = None
    critical_pressure_level: int = 4


@dataclass(frozen=True)
class RunPaths:
    root: Path

    @property
    def identity(self) -> Path:
        return self.root / "run_identity.json"

    @property
    def status(self) -> Path:
        return self.root / "run_status.json"

    @property
    def events(self) -> Path:
        return self.root / "events.jsonl"

    @property
    def lock(self) -> Path:
        return self.root / "run.lock"

    @property
    def draws(self) -> Path:
        return self.root / "draws"

    @property
    def quarantine(self) -> Path:
        return self.root / "quarantine"

    @property
    def failures(self) -> Path:
        return self.root / "failures"

    @property
    def history(self) -> Path:
        return self.root / "history"

    @property
    def crash_log(self) -> Path:
        return self.root / "crash_tracebacks.log"

    @property
    def duckdb_temp(self) -> Path:
        return self.root / "duckdb-temp"

    @property
    def manifest(self) -> Path:
        return self.root / "run_manifest.json"

    @property
    def complete_marker(self) -> Path:
        return self.root / "RUN_COMPLETE.json"

    def draw_directory(self, draw_index: int) -> Path:
        return self.draws / f"{DRAW_DIRECTORY_PREFIX}{draw_index:06d}"


# ---------------------------------------------------------------------------
# Durable file primitives
# ---------------------------------------------------------------------------


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1_048_576), b""):
            digest.update(block)
    return digest.hexdigest()


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _fsync_file(path: Path) -> None:
    with path.open("rb+") as handle:
        os.fsync(handle.fileno())


def atomic_write_bytes(path: Path, data: bytes) -> None:
    """Write via a same-directory temporary file, fsync, and atomic rename."""
    temporary = path.with_name(f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
    with temporary.open("wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    _fsync_directory(path.parent)


def _json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, Path):
        return str(value)
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


def _canonical_json(value: Any) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True, default=_json_default) + "\n").encode("utf-8")


def atomic_write_json(path: Path, value: Any) -> None:
    atomic_write_bytes(path, _canonical_json(value))


def _append_event(paths: RunPaths, event: dict[str, Any]) -> None:
    line = json.dumps({"at": _utc_now(), **event}, sort_keys=True, default=_json_default) + "\n"
    with paths.events.open("a", encoding="utf-8") as handle:
        handle.write(line)
        handle.flush()
        os.fsync(handle.fileno())


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Tables and validation
# ---------------------------------------------------------------------------


def _vectors_table(records: Sequence[catalog.RandomizationDraw]) -> pa.Table:
    columns: dict[str, list[Any]] = {field.name: [] for field in VECTOR_SCHEMA}
    for record in records:
        count = len(record.vector.minute_starts)
        columns["experiment"].extend([record.experiment] * count)
        columns["draw_index"].extend([record.draw_index] * count)
        columns["period"].extend([record.period] * count)
        columns["minute_start"].extend(record.vector.minute_starts)
        columns["request_count"].extend(record.vector.request_counts)
        columns["it_tokens_sum"].extend(record.vector.input_tokens)
        columns["ot_tokens_sum"].extend(record.vector.output_tokens)
    return pa.table({name: pa.array(values, type=VECTOR_SCHEMA.field(name).type) for name, values in columns.items()})


def _statistics_table(records: Sequence[catalog.RandomizationDraw]) -> pa.Table:
    columns: dict[str, list[Any]] = {field.name: [] for field in STATISTICS_SCHEMA}
    for record in records:
        if set(record.metrics) != set(METRIC_FIELDS):
            raise RuntimeError("draw metrics do not match the approved statistics schema")
        columns["experiment"].append(record.experiment)
        columns["draw_index"].append(record.draw_index)
        columns["period"].append(record.period)
        for name in METRIC_FIELDS:
            columns[name].append(record.metrics[name])
    return pa.table(
        {name: pa.array(values, type=STATISTICS_SCHEMA.field(name).type) for name, values in columns.items()}
    )


def _validate_draw_tables(
    vectors: pa.Table,
    statistics: pa.Table,
    *,
    draw_index: int,
    identity: dict[str, Any],
) -> dict[str, Any]:
    """Validate read-back tables semantically; raise CheckpointValidationError on any failure."""
    if not vectors.schema.equals(VECTOR_SCHEMA, check_metadata=False):
        raise CheckpointValidationError("vector schema differs from the expected schema")
    if not statistics.schema.equals(STATISTICS_SCHEMA, check_metadata=False):
        raise CheckpointValidationError("statistics schema differs from the expected schema")
    window_start = datetime.fromisoformat(identity["window"]["start_inclusive"])
    total_minutes = int(identity["window"]["minutes"])
    half = total_minutes // 2
    expected_lengths = {"full": total_minutes, "first_half": half, "second_half": total_minutes - half}
    expected_first = {"full": 0, "first_half": 0, "second_half": half}
    summary = identity["derivative_summary"]

    vector_rows = vectors.to_pylist()
    statistic_rows = statistics.to_pylist()
    if len(statistic_rows) != len(EXPECTED_DRAW_PERIODS):
        raise CheckpointValidationError("statistics table does not have one row per expected vector")
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in vector_rows:
        if row["draw_index"] != draw_index:
            raise CheckpointValidationError("vector row has the wrong draw_index")
        grouped.setdefault((row["experiment"], row["period"]), []).append(row)
    if list(grouped) != list(EXPECTED_DRAW_PERIODS):
        raise CheckpointValidationError("vector experiment/period groups differ from the approved set")

    rebuilt: dict[tuple[str, str], catalog.MinuteDemandVector] = {}
    for key, rows in grouped.items():
        period = key[1]
        if len(rows) != expected_lengths[period]:
            raise CheckpointValidationError(f"{key} has {len(rows)} minutes, expected {expected_lengths[period]}")
        for position, row in enumerate(rows):
            expected_minute = window_start + timedelta(minutes=expected_first[period] + position)
            if row["minute_start"] != expected_minute:
                raise CheckpointValidationError(f"{key} minute grid is not the exact normalized window")
        rebuilt[key] = catalog.MinuteDemandVector(
            minute_starts=tuple(row["minute_start"] for row in rows),
            request_counts=tuple(row["request_count"] for row in rows),
            input_tokens=tuple(row["it_tokens_sum"] for row in rows),
            output_tokens=tuple(row["ot_tokens_sum"] for row in rows),
        )

    for expected_key, row in zip(EXPECTED_DRAW_PERIODS, statistic_rows):
        if (row["experiment"], row["period"]) != expected_key or row["draw_index"] != draw_index:
            raise CheckpointValidationError("statistics rows are not in the expected order")
        recomputed = catalog._vector_metrics(rebuilt[expected_key])
        stored = {name: row[name] for name in METRIC_FIELDS}
        if recomputed != stored:
            raise CheckpointValidationError(f"stored statistics for {expected_key} differ from recomputed values")
        if expected_key[1] == "full" and (
            recomputed["request_count_total"] != summary["request_count"]
            or recomputed["input_tokens_total"] != summary["input_tokens"]
            or recomputed["output_tokens_total"] != summary["output_tokens"]
        ):
            raise CheckpointValidationError(f"{expected_key} failed global conservation")

    full = rebuilt[("within_week", "full")]
    first = rebuilt[("within_week", "first_half")]
    second = rebuilt[("within_week", "second_half")]
    for name in ("request_counts", "input_tokens", "output_tokens"):
        if getattr(first, name) + getattr(second, name) != getattr(full, name):
            raise CheckpointValidationError("within-week halves do not recombine to the full vector")
    return {
        "vector_rows": len(vector_rows),
        "statistics_rows": len(statistic_rows),
        "full_vector_conservation": "exact",
        "within_week_half_recombination": "exact",
        "statistics_recomputed_from_vectors": "exact",
    }


# ---------------------------------------------------------------------------
# Identity
# ---------------------------------------------------------------------------


def implementation_fingerprint() -> str:
    """Hash the source of every function that determines draw content."""
    parts = [
        inspect.getsource(function)
        for function in (
            catalog._derived_seed,
            catalog.make_account_rotation_offsets,
            catalog.empirical_p99,
            catalog._vector_metrics,
            catalog.rotate_account_minute_derivative,
            catalog.summarize_account_minute_derivative,
            catalog.compute_account_rotation_draw,
            _vectors_table,
            _statistics_table,
            _validate_draw_tables,
        )
    ]
    parts.extend(
        [
            repr(catalog.APPROVED_ROTATION_EXPERIMENTS),
            VECTOR_SCHEMA.to_string(),
            STATISTICS_SCHEMA.to_string(),
            repr(EXPECTED_DRAW_PERIODS),
            str(RUNNER_FORMAT_VERSION),
        ]
    )
    return hashlib.sha256("\n\0\n".join(parts).encode("utf-8")).hexdigest()


def _git_revision() -> dict[str, Any]:
    root = Path(__file__).resolve().parents[1]
    try:
        head = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True, timeout=10, check=True
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=no"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        ).stdout.strip()
        return {"head": head, "tracked_changes_present": bool(dirty)}
    except (OSError, subprocess.SubprocessError):
        return {"head": None, "tracked_changes_present": None}


def _configure_connection(connection: duckdb.DuckDBPyConnection, config: RunnerConfig, paths: RunPaths) -> None:
    paths.duckdb_temp.mkdir(exist_ok=True)
    connection.execute(f"SET threads = {int(config.duckdb_threads)}")
    connection.execute("SET memory_limit = ?", [config.duckdb_memory_limit])
    connection.execute("SET max_temp_directory_size = ?", [config.duckdb_max_temp_directory_size])
    connection.execute("SET temp_directory = ?", [str(paths.duckdb_temp)])
    connection.execute("SET enable_progress_bar = false")


def build_run_identity(config: RunnerConfig, connection: duckdb.DuckDBPyConnection) -> tuple[dict[str, Any], tuple[str, ...]]:
    """Compute the identity that every resumed session must reproduce exactly."""
    derivative = Path(config.derivative_path).resolve()
    checksum = sha256_file(derivative)
    if config.expected_derivative_sha256 is not None and checksum != config.expected_derivative_sha256:
        raise IncompatibleRunError("input derivative checksum does not match its approved provenance")
    total_minutes = int((config.window_end - config.window_start).total_seconds() // 60)
    if total_minutes != config.day_minutes * 14:
        raise ValueError("the approved initial design requires exactly fourteen complete days")
    summary, account_order, top_input_accounts = catalog.summarize_account_minute_derivative(str(derivative), connection)
    account_digest = hashlib.sha256("\n".join(account_order).encode("utf-8")).hexdigest()
    identity = {
        "runner_format_version": RUNNER_FORMAT_VERSION,
        "input_derivative": {"path": str(derivative), "sha256": checksum, "size_bytes": derivative.stat().st_size},
        "derivative_summary": asdict(summary),
        "window": {
            "start_inclusive": config.window_start.isoformat(),
            "end_exclusive": config.window_end.isoformat(),
            "minutes": total_minutes,
            "day_minutes": config.day_minutes,
            "days": 14,
        },
        "seed_configuration": {
            "master_seed": config.master_seed,
            "rng": RNG_DESCRIPTION,
            "draw_identity": "draw content depends only on this identity and the non-negative integer draw_index",
        },
        "account_ordering": {"order": "ascending user_id", "count": len(account_order), "sha256": account_digest},
        "top_input_accounts": list(top_input_accounts),
        "methodology": {
            "experiments": list(catalog.APPROVED_ROTATION_EXPERIMENTS),
            "offset_distributions": OFFSET_DISTRIBUTIONS,
            "joint_movement": "request_count, it_tokens_sum, and ot_tokens_sum move with the same account-minute offset",
            "p99": P99_DEFINITION,
            "expected_draw_periods": [list(item) for item in EXPECTED_DRAW_PERIODS],
        },
        "output_schema": {"vectors": VECTOR_SCHEMA.to_string(), "statistics": STATISTICS_SCHEMA.to_string()},
        "implementation": {
            "fingerprint_sha256": implementation_fingerprint(),
            "python": f"{sys.version_info.major}.{sys.version_info.minor}",
            "duckdb": duckdb.__version__,
            "pyarrow": pa.__version__,
        },
    }
    return identity, account_order


def identity_sha256(identity: dict[str, Any]) -> str:
    return hashlib.sha256(_canonical_json(identity)).hexdigest()


def _identity_differences(expected: Any, actual: Any, prefix: str = "") -> list[str]:
    if isinstance(expected, dict) and isinstance(actual, dict):
        differences: list[str] = []
        for key in sorted(set(expected) | set(actual)):
            differences.extend(_identity_differences(expected.get(key), actual.get(key), f"{prefix}.{key}" if prefix else key))
        return differences
    return [] if expected == actual else [prefix or "<root>"]


# ---------------------------------------------------------------------------
# Draw engines
# ---------------------------------------------------------------------------


class DrawEngine:
    """What a run directory computes; the durable runner around it is shared.

    ``build_identity`` returns the identity every resumed session must
    reproduce exactly; ``compute_draw`` returns the (vectors, statistics)
    tables for one draw; ``validate_tables`` semantically validates read-back
    tables and raises :class:`CheckpointValidationError`.
    """

    kind = "checkpointed_account_rotation_run"

    def build_identity(self, connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        raise NotImplementedError

    def compute_draw(
        self, connection: duckdb.DuckDBPyConnection, identity: dict[str, Any], draw_index: int
    ) -> tuple[pa.Table, pa.Table]:
        raise NotImplementedError

    def validate_tables(
        self, vectors: pa.Table, statistics: pa.Table, *, draw_index: int, identity: dict[str, Any]
    ) -> dict[str, Any]:
        raise NotImplementedError


class Round1Engine(DrawEngine):
    """The approved round-1 fourteen-day design, unchanged (the default engine)."""

    def __init__(self, config: RunnerConfig):
        self.config = config
        self.account_order: tuple[str, ...] = ()

    def build_identity(self, connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        identity, self.account_order = build_run_identity(self.config, connection)
        return identity

    def compute_draw(
        self, connection: duckdb.DuckDBPyConnection, identity: dict[str, Any], draw_index: int
    ) -> tuple[pa.Table, pa.Table]:
        records = catalog.compute_account_rotation_draw(
            str(Path(self.config.derivative_path).resolve()),
            self.config.window_start,
            self.config.window_end,
            connection,
            summary=catalog.AccountMinuteDerivativeSummary(**identity["derivative_summary"]),
            account_order=self.account_order,
            top_input_accounts=tuple(identity["top_input_accounts"]),
            master_seed=self.config.master_seed,
            draw_index=draw_index,
            day_minutes=self.config.day_minutes,
        )
        return _vectors_table(records), _statistics_table(records)

    def validate_tables(
        self, vectors: pa.Table, statistics: pa.Table, *, draw_index: int, identity: dict[str, Any]
    ) -> dict[str, Any]:
        return _validate_draw_tables(vectors, statistics, draw_index=draw_index, identity=identity)


# ---------------------------------------------------------------------------
# Resource telemetry
# ---------------------------------------------------------------------------


def measured_peak_rss_bytes() -> int:
    """Kernel-maintained lifetime peak RSS of this process (getrusage ru_maxrss)."""
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value if sys.platform == "darwin" else value * 1024)


def _directory_bytes(path: Path) -> int:
    total = 0
    for entry in path.rglob("*") if path.exists() else ():
        try:
            if entry.is_file():
                total += entry.stat().st_size
        except OSError:
            continue
    return total


class ResourceSampler:
    """Background thread sampling RSS / scratch bytes and writing heartbeats.

    Samples are periodic: a short-lived spike between samples can be missed.
    The thread lives in the measured process, so it cannot report anything
    after that process is killed; the last heartbeat time then shows staleness.
    """

    def __init__(
        self,
        interval: float,
        heartbeat_interval: float,
        temp_directory: Path,
        heartbeat: Callable[[], None],
        on_sample: Callable[[int], None] | None = None,
        on_heartbeat: Callable[[], None] | None = None,
    ):
        self._on_sample = on_sample
        self._on_heartbeat = on_heartbeat
        self._interval = interval
        self._heartbeat_interval = heartbeat_interval
        self._temp_directory = temp_directory
        self._heartbeat = heartbeat
        self._process = psutil.Process()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._window_rss = 0
        self._window_temp = 0
        self._window_samples = 0
        self._session_rss = 0
        self._session_temp = 0
        self._thread = threading.Thread(target=self._run, name="resource-sampler", daemon=True)

    def start(self) -> None:
        self.sample()
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=max(5.0, 2 * self._interval))
        self.sample()

    def sample(self) -> None:
        try:
            rss = self._process.memory_info().rss
        except psutil.Error:
            rss = 0
        temp_bytes = _directory_bytes(self._temp_directory)
        with self._lock:
            self._window_rss = max(self._window_rss, rss)
            self._window_temp = max(self._window_temp, temp_bytes)
            self._window_samples += 1
            self._session_rss = max(self._session_rss, rss)
            self._session_temp = max(self._session_temp, temp_bytes)
        if self._on_sample is not None:
            self._on_sample(rss)

    def take_window(self) -> dict[str, Any]:
        self.sample()
        with self._lock:
            result = {
                "sampled_peak_rss_bytes": self._window_rss,
                "sampled_peak_temp_directory_bytes": self._window_temp,
                "sample_count": self._window_samples,
            }
            self._window_rss = 0
            self._window_temp = 0
            self._window_samples = 0
        return result

    def session_peaks(self) -> dict[str, int]:
        with self._lock:
            return {
                "sampled_peak_rss_bytes": self._session_rss,
                "sampled_peak_temp_directory_bytes": self._session_temp,
            }

    def _run(self) -> None:
        last_heartbeat = 0.0
        while not self._stop.wait(self._interval):
            self.sample()
            now = time.monotonic()
            if now - last_heartbeat >= self._heartbeat_interval:
                last_heartbeat = now
                try:
                    self._heartbeat()
                except OSError:
                    pass
                if self._on_heartbeat is not None:
                    self._on_heartbeat()


TELEMETRY_NOTES = {
    "measured_peak_rss_bytes": (
        "getrusage(RUSAGE_SELF).ru_maxrss: kernel high-water mark for this whole process (Python and in-process "
        "DuckDB) since process start; monotone, so per-draw values are lifetime-to-date, not per-draw peaks."
    ),
    "sampled_peak_rss_bytes": "psutil current RSS sampled periodically by an in-process thread; can miss short spikes.",
    "sampled_peak_temp_directory_bytes": (
        "periodic size of the DuckDB temp directory; can miss short spill spikes and excludes other scratch."
    ),
    "self_monitoring_limits": (
        "All telemetry is collected by the measured process. Nothing is recorded after SIGKILL, power loss, or "
        "an OS-level kill; the last heartbeat then becomes stale."
    ),
    "timeouts": (
        "run_deadline_seconds is checked only between draws and cannot interrupt a stuck draw. "
        "per_draw_hard_timeout_seconds uses faulthandler.dump_traceback_later(exit=True): a C watchdog thread "
        "writes all Python thread tracebacks to crash_tracebacks.log and calls _exit(1). It bypasses Python "
        "cleanup, so no error JSON is written and the status remains 'running' with a stale heartbeat."
    ),
}


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------


def _parse_draw_directory(name: str) -> int | None:
    if not name.startswith(DRAW_DIRECTORY_PREFIX):
        return None
    suffix = name[len(DRAW_DIRECTORY_PREFIX):]
    return int(suffix) if suffix.isdigit() and len(suffix) == 6 else None


def validate_draw_checkpoint(
    paths: RunPaths, draw_index: int, identity: dict[str, Any], validator: Callable[..., dict[str, Any]] | None = None
) -> dict[str, Any]:
    """Return the validated marker or raise; never infer completion from existence alone."""
    validator = validator or _validate_draw_tables
    directory = paths.draw_directory(draw_index)
    marker_path = directory / DRAW_MARKER_FILE
    if not marker_path.is_file():
        raise CheckpointValidationError("completion marker is missing")
    try:
        marker = _read_json(marker_path)
    except (OSError, ValueError) as error:
        raise CheckpointValidationError(f"completion marker is unreadable: {error!r}") from error
    if marker.get("run_identity_sha256") != identity_sha256(identity):
        raise IncompatibleRunError(
            f"draw {draw_index} checkpoint belongs to run identity {marker.get('run_identity_sha256')!r}"
        )
    if marker.get("draw_index") != draw_index or marker.get("runner_format_version") != RUNNER_FORMAT_VERSION:
        raise CheckpointValidationError("completion marker does not describe this draw")
    files = marker.get("files", {})
    if set(files) != set(DRAW_FILES):
        raise CheckpointValidationError("completion marker does not list exactly the expected files")
    for name in DRAW_FILES:
        path = directory / name
        if not path.is_file():
            raise CheckpointValidationError(f"{name} is missing")
        if path.stat().st_size != files[name]["size_bytes"] or sha256_file(path) != files[name]["sha256"]:
            raise CheckpointValidationError(f"{name} does not match its recorded size/checksum")
    try:
        vectors = pq.read_table(directory / VECTOR_FILE)
        statistics = pq.read_table(directory / STATISTICS_FILE)
        _read_json(directory / DIAGNOSTICS_FILE)
    except (OSError, ValueError, pa.ArrowException) as error:
        raise CheckpointValidationError(f"checkpoint file is unreadable: {error!r}") from error
    validator(vectors, statistics, draw_index=draw_index, identity=identity)
    return marker


class _Session:
    def __init__(
        self, config: RunnerConfig, paths: RunPaths, target_draws: int, fault_hook: FaultHook | None, engine: DrawEngine
    ):
        self.engine = engine
        self.stop_reason: str | None = None
        self.config = config
        self.paths = paths
        self.target_draws = target_draws
        self.fault_hook = fault_hook or (lambda stage, draw_index: None)
        self.session_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
        self.started_monotonic = time.monotonic()
        self.started_at = _utc_now()
        self.status_lock = threading.Lock()
        self.status: dict[str, Any] = {}
        self.identity: dict[str, Any] | None = None
        self.identity_digest: str | None = None
        self.completed: set[int] = set()
        self.quarantined: list[dict[str, Any]] = []
        self.draw_telemetry: list[dict[str, Any]] = []
        self.sampler: ResourceSampler | None = None
        self.preflight_state: dict[str, Any] | None = None
        self.connection: duckdb.DuckDBPyConnection | None = None

    # -- status -----------------------------------------------------------
    def write_status(self, **updates: Any) -> None:
        with self.status_lock:
            self.status.update(updates)
            self.status["updated_at"] = _utc_now()
            self.status["measured_peak_rss_bytes"] = measured_peak_rss_bytes()
            if self.sampler is not None:
                self.status["sampled_session_peaks"] = self.sampler.session_peaks()
            atomic_write_json(self.paths.status, self.status)

    def heartbeat(self) -> None:
        self.write_status()

    # -- resource safeguards (inactive unless configured) ----------------------
    def _request_stop(self, reason: str) -> None:
        if self.stop_reason is None:
            self.stop_reason = reason
            if self.connection is not None:
                try:
                    self.connection.interrupt()
                except Exception:  # noqa: BLE001 - interruption is best effort
                    pass

    def on_sample(self, rss: int) -> None:
        if self.config.rss_hard_stop_bytes is not None and rss > self.config.rss_hard_stop_bytes:
            self._request_stop(f"sampled RSS {rss} exceeded hard stop {self.config.rss_hard_stop_bytes}")

    def on_heartbeat(self) -> None:
        if self.config.pressure_reader is not None:
            level = self.config.pressure_reader()
            if level is not None and level >= self.config.critical_pressure_level:
                self._request_stop(f"system memory pressure level {level} is critical")

    # -- identity and scanning ------------------------------------------------
    def establish_identity(self, connection: duckdb.DuckDBPyConnection) -> None:
        identity = self.engine.build_identity(connection)
        if self.paths.identity.exists():
            try:
                stored = _read_json(self.paths.identity)
            except (OSError, ValueError) as error:
                raise IncompatibleRunError(f"stored run identity is unreadable: {error!r}") from error
            differences = _identity_differences(stored, identity)
            if differences:
                raise IncompatibleRunError(
                    "refusing to resume: run identity differs in " + ", ".join(differences[:20])
                )
        else:
            if self.paths.draws.exists() and any(self.paths.draws.iterdir()):
                raise IncompatibleRunError("draw checkpoints exist without a run identity; refusing to adopt them")
            atomic_write_json(self.paths.identity, identity)
            _append_event(self.paths, {"event": "identity_created", "session_id": self.session_id})
        self.identity = identity
        self.identity_digest = identity_sha256(identity)

    def _quarantine(self, path: Path, reason: str) -> None:
        self.paths.quarantine.mkdir(exist_ok=True)
        destination = self.paths.quarantine / f"{path.name.lstrip('.')}-{self.session_id}-{uuid.uuid4().hex[:6]}"
        os.replace(path, destination)
        _fsync_directory(self.paths.quarantine)
        entry = {"source": path.name, "moved_to": destination.name, "reason": reason, "session_id": self.session_id}
        self.quarantined.append(entry)
        _append_event(self.paths, {"event": "quarantined", **entry})

    def scan_checkpoints(self) -> None:
        assert self.identity is not None
        self.paths.draws.mkdir(exist_ok=True)
        for entry in sorted(self.paths.draws.iterdir()):
            if entry.name.startswith(TEMPORARY_DRAW_PREFIX):
                self._quarantine(entry, "incomplete temporary draw directory from an interrupted write")
                continue
            draw_index = _parse_draw_directory(entry.name)
            if draw_index is None or not entry.is_dir():
                self._quarantine(entry, "unexpected entry in draws directory")
                continue
            try:
                validate_draw_checkpoint(self.paths, draw_index, self.identity, self.engine.validate_tables)
            except CheckpointValidationError as error:
                self._quarantine(entry, f"rejected checkpoint: {error}")
                continue
            self.completed.add(draw_index)

    # -- draws ----------------------------------------------------------------
    def run_draw(self, connection: duckdb.DuckDBPyConnection, draw_index: int) -> None:
        assert self.identity is not None and self.sampler is not None
        self.sampler.take_window()
        started_at = _utc_now()
        started = time.monotonic()
        self.write_status(current_draw={"draw_index": draw_index, "started_at": started_at})
        if self.config.per_draw_hard_timeout_seconds is not None and self.config.crash_diagnostics:
            faulthandler.dump_traceback_later(self.config.per_draw_hard_timeout_seconds, exit=True, file=self._crash_handle)
        try:
            vectors, statistics = self.engine.compute_draw(connection, self.identity, draw_index)
            compute_seconds = time.monotonic() - started
            self.fault_hook("computed", draw_index)

            temporary = self.paths.draws / f"{TEMPORARY_DRAW_PREFIX}{draw_index:06d}.tmp-{self.session_id}"
            temporary.mkdir()
            pq.write_table(vectors, temporary / VECTOR_FILE, compression="zstd")
            _fsync_file(temporary / VECTOR_FILE)
            self.fault_hook("vectors_written", draw_index)
            pq.write_table(statistics, temporary / STATISTICS_FILE, compression="zstd")
            _fsync_file(temporary / STATISTICS_FILE)
            window = self.sampler.take_window()
            diagnostics = {
                "draw_index": draw_index,
                "session_id": self.session_id,
                "started_at": started_at,
                "compute_seconds": compute_seconds,
                "measured_peak_rss_bytes_lifetime_to_date": measured_peak_rss_bytes(),
                **window,
                "sample_interval_seconds": self.config.sample_interval_seconds,
                "telemetry_notes": TELEMETRY_NOTES,
            }
            if self.preflight_state is not None:
                diagnostics["preflight_machine_state"] = self.preflight_state
            atomic_write_json(temporary / DIAGNOSTICS_FILE, diagnostics)
            self.fault_hook("files_written", draw_index)

            # Read back from disk and validate before any completion marker exists.
            read_vectors = pq.read_table(temporary / VECTOR_FILE)
            read_statistics = pq.read_table(temporary / STATISTICS_FILE)
            if not read_vectors.equals(vectors) or not read_statistics.equals(statistics):
                raise CheckpointValidationError("read-back tables differ from the computed tables")
            validation = self.engine.validate_tables(
                read_vectors, read_statistics, draw_index=draw_index, identity=self.identity
            )
            del read_vectors, read_statistics
            marker = {
                "runner_format_version": RUNNER_FORMAT_VERSION,
                "run_identity_sha256": self.identity_digest,
                "draw_index": draw_index,
                "session_id": self.session_id,
                "completed_at": _utc_now(),
                "files": {
                    name: {"sha256": sha256_file(temporary / name), "size_bytes": (temporary / name).stat().st_size}
                    for name in DRAW_FILES
                },
                "validation": validation,
            }
            atomic_write_json(temporary / DRAW_MARKER_FILE, marker)
            self.fault_hook("marker_written", draw_index)
            final = self.paths.draw_directory(draw_index)
            if final.exists():
                raise CheckpointValidationError(f"draw directory {final.name} appeared during computation")
            os.rename(temporary, final)
            _fsync_directory(self.paths.draws)
            self.fault_hook("committed", draw_index)
        finally:
            if self.config.per_draw_hard_timeout_seconds is not None and self.config.crash_diagnostics:
                faulthandler.cancel_dump_traceback_later()
        elapsed = time.monotonic() - started
        self.completed.add(draw_index)
        telemetry = {
            "draw_index": draw_index,
            "elapsed_seconds": elapsed,
            "compute_seconds": compute_seconds,
            "measured_peak_rss_bytes_lifetime_to_date": diagnostics["measured_peak_rss_bytes_lifetime_to_date"],
            "sampled_peak_rss_bytes": window["sampled_peak_rss_bytes"],
            "sampled_peak_temp_directory_bytes": window["sampled_peak_temp_directory_bytes"],
        }
        self.draw_telemetry.append(telemetry)
        _append_event(self.paths, {"event": "draw_completed", "session_id": self.session_id, **telemetry})
        self.write_status(current_draw=None, completed_draws=len(self.completed), last_completed_draw=draw_index)

    # -- finalization ---------------------------------------------------------
    def finalize(self) -> dict[str, Any]:
        assert self.identity is not None
        draws = []
        for draw_index in range(self.target_draws):
            marker = validate_draw_checkpoint(self.paths, draw_index, self.identity, self.engine.validate_tables)
            diagnostics = _read_json(self.paths.draw_directory(draw_index) / DIAGNOSTICS_FILE)
            draws.append(
                {
                    "draw_index": draw_index,
                    "marker_sha256": sha256_file(self.paths.draw_directory(draw_index) / DRAW_MARKER_FILE),
                    "files": marker["files"],
                    "computed_in_session": marker["session_id"],
                    "compute_seconds": diagnostics["compute_seconds"],
                }
            )
        manifest = {
            "kind": self.engine.kind,
            "run_identity_sha256": self.identity_digest,
            "target_draws": self.target_draws,
            "validated_draws": len(draws),
            "finalized_in_session": self.session_id,
            "finalized_at": _utc_now(),
            "draws": draws,
            "quarantined_this_session": self.quarantined,
            "session_telemetry": {
                "measured_peak_rss_bytes": measured_peak_rss_bytes(),
                **(self.sampler.session_peaks() if self.sampler else {}),
                "draws_computed_this_session": len(self.draw_telemetry),
                "notes": TELEMETRY_NOTES,
            },
            "code_revision_informational": _git_revision(),
        }
        atomic_write_json(self.paths.manifest, manifest)
        complete = {
            "run_identity_sha256": self.identity_digest,
            "target_draws": self.target_draws,
            "session_id": self.session_id,
            "manifest_sha256": sha256_file(self.paths.manifest),
            "completed_at": _utc_now(),
        }
        atomic_write_json(self.paths.complete_marker, complete)
        _append_event(self.paths, {"event": "run_completed", "session_id": self.session_id, "target_draws": self.target_draws})
        return complete

    def archive_previous_completion(self) -> None:
        if self.paths.complete_marker.exists():
            self.paths.history.mkdir(exist_ok=True)
            os.replace(self.paths.complete_marker, self.paths.history / f"RUN_COMPLETE-before-{self.session_id}.json")
            _fsync_directory(self.paths.root)

    # -- failure ----------------------------------------------------------------
    def record_failure(self, error: BaseException, state: str) -> Path:
        self.paths.failures.mkdir(exist_ok=True)
        report = {
            "session_id": self.session_id,
            "state": state,
            "exception_type": type(error).__name__,
            "exception": repr(error),
            "traceback": traceback.format_exception(type(error), error, error.__traceback__),
            "current_draw": self.status.get("current_draw"),
            "completed_draws": sorted(self.completed),
            "measured_peak_rss_bytes": measured_peak_rss_bytes(),
            "sampled_session_peaks": self.sampler.session_peaks() if self.sampler else None,
            "recorded_at": _utc_now(),
        }
        path = self.paths.failures / f"error-{self.session_id}.json"
        atomic_write_json(path, report)
        _append_event(self.paths, {"event": "failure", "session_id": self.session_id, "state": state, "report": path.name})
        return path


def _acquire_lock(paths: RunPaths) -> Any:
    handle = paths.lock.open("a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        handle.close()
        if error.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
            raise RunLockedError(f"another session holds {paths.lock}") from error
        raise
    handle.seek(0)
    handle.truncate()
    handle.write(json.dumps({"pid": os.getpid(), "host": socket.gethostname(), "at": _utc_now()}) + "\n")
    handle.flush()
    return handle


def run_checkpointed_rotation(
    config: RunnerConfig,
    run_directory: Path,
    *,
    target_draws: int,
    draw_order: Iterable[int] | None = None,
    max_new_draws: int | None = None,
    fault_hook: FaultHook | None = None,
    engine: DrawEngine | None = None,
) -> dict[str, Any]:
    """Run or resume draws ``0..target_draws-1`` with durable per-draw checkpoints.

    Returns a small summary; the authoritative record is the run directory.
    ``draw_order`` changes only execution order (tests use it to prove order
    independence).  ``max_new_draws`` stops cleanly after that many new draws
    so long runs can be executed in resumable batches.
    """
    if target_draws <= 0:
        raise ValueError("target_draws must be positive")
    order = list(range(target_draws)) if draw_order is None else list(draw_order)
    if sorted(order) != list(range(target_draws)):
        raise ValueError("draw_order must be a permutation of range(target_draws)")
    paths = RunPaths(Path(run_directory))
    paths.root.mkdir(parents=True, exist_ok=True)
    lock_handle = _acquire_lock(paths)
    session = _Session(config, paths, target_draws, fault_hook, engine or Round1Engine(config))
    crash_handle = None
    previous_handlers: dict[int, Any] = {}
    connection: duckdb.DuckDBPyConnection | None = None
    try:
        if config.crash_diagnostics:
            crash_handle = paths.crash_log.open("a", encoding="utf-8")
            crash_handle.write(f"\n=== session {session.session_id} pid {os.getpid()} started {session.started_at}\n")
            crash_handle.flush()
            faulthandler.enable(file=crash_handle, all_threads=True)
        session._crash_handle = crash_handle  # type: ignore[attr-defined]
        if config.install_signal_handlers and threading.current_thread() is threading.main_thread():
            def _terminate(signum: int, _frame: Any) -> None:
                raise TerminationRequested(f"received signal {signal.Signals(signum).name}")

            for signum in (signal.SIGTERM, signal.SIGHUP):
                previous_handlers[signum] = signal.signal(signum, _terminate)

        session.status = {
            "state": "initializing",
            "session_id": session.session_id,
            "pid": os.getpid(),
            "host": socket.gethostname(),
            "session_started_at": session.started_at,
            "target_draws": target_draws,
            "heartbeat_interval_seconds": config.heartbeat_interval_seconds,
        }
        session.write_status()
        _append_event(paths, {"event": "session_started", "session_id": session.session_id, "pid": os.getpid(), "target_draws": target_draws})
        try:
            connection = duckdb.connect()
            session.connection = connection
            _configure_connection(connection, config, paths)
            session.establish_identity(connection)
            session.archive_previous_completion()
            session.scan_checkpoints()
            session.sampler = ResourceSampler(
                config.sample_interval_seconds,
                config.heartbeat_interval_seconds,
                paths.duckdb_temp,
                session.heartbeat,
                on_sample=session.on_sample if config.rss_hard_stop_bytes is not None else None,
                on_heartbeat=session.on_heartbeat if config.pressure_reader is not None else None,
            )
            session.sampler.start()
            session.write_status(
                state="running",
                run_identity_sha256=session.identity_digest,
                completed_draws=len(session.completed & set(range(target_draws))),
                resumed_valid_draws=sorted(session.completed),
                quarantined_this_session=len(session.quarantined),
                current_draw=None,
            )
            new_draws = 0
            for draw_index in order:
                if draw_index in session.completed:
                    continue
                if max_new_draws is not None and new_draws >= max_new_draws:
                    break
                if config.run_deadline_seconds is not None and time.monotonic() - session.started_monotonic > config.run_deadline_seconds:
                    _append_event(paths, {"event": "soft_deadline_reached", "session_id": session.session_id})
                    break
                if session.stop_reason is not None:
                    break
                if config.preflight is not None:
                    session.preflight_state, failures = config.preflight()
                    if failures:
                        _append_event(paths, {"event": "stopped_preflight", "session_id": session.session_id,
                                              "failures": failures, "machine_state": session.preflight_state})
                        session.write_status(state="stopped_preflight", preflight_failures=failures,
                                             remaining_draws=len(set(range(target_draws)) - session.completed))
                        return {"state": "stopped_preflight", "failures": failures, "run_directory": str(paths.root)}
                try:
                    session.run_draw(connection, draw_index)
                except Exception:
                    if session.stop_reason is None:
                        raise
                    _append_event(paths, {"event": "stopped_resource_hard_limit", "session_id": session.session_id,
                                          "draw_index": draw_index, "reason": session.stop_reason})
                    session.write_status(state="stopped_resource_hard_limit", stop_reason=session.stop_reason,
                                         current_draw=None)
                    return {"state": "stopped_resource_hard_limit", "reason": session.stop_reason,
                            "run_directory": str(paths.root)}
                new_draws += 1
                if session.stop_reason is not None:
                    break
                if config.rss_review_bytes is not None:
                    last = session.draw_telemetry[-1]
                    peak = max(last["sampled_peak_rss_bytes"], last["measured_peak_rss_bytes_lifetime_to_date"])
                    if peak > config.rss_review_bytes:
                        _append_event(paths, {"event": "stopped_rss_review", "session_id": session.session_id,
                                              "draw_index": draw_index, "peak_rss_bytes": peak})
                        session.write_status(state="stopped_rss_review", review_peak_rss_bytes=peak,
                                             remaining_draws=len(set(range(target_draws)) - session.completed))
                        return {"state": "stopped_rss_review", "peak_rss_bytes": peak, "run_directory": str(paths.root)}
            remaining = sorted(set(range(target_draws)) - session.completed)
            if remaining and session.stop_reason is not None:
                _append_event(paths, {"event": "stopped_resource_hard_limit", "session_id": session.session_id,
                                      "reason": session.stop_reason})
                session.write_status(state="stopped_resource_hard_limit", stop_reason=session.stop_reason,
                                     remaining_draws=len(remaining))
                return {"state": "stopped_resource_hard_limit", "reason": session.stop_reason,
                        "remaining_draws": remaining, "run_directory": str(paths.root)}
            if remaining:
                session.write_status(state="stopped_resumable", remaining_draws=len(remaining))
                return {"state": "stopped_resumable", "remaining_draws": remaining, "run_directory": str(paths.root)}
            complete = session.finalize()
            session.write_status(state="completed", remaining_draws=0, run_complete=complete)
            return {"state": "completed", "run_directory": str(paths.root), **complete}
        except BaseException as error:
            state = "interrupted" if isinstance(error, (TerminationRequested, KeyboardInterrupt)) else "failed"
            report = session.record_failure(error, state)
            try:
                session.write_status(state=state, failure_report=report.name)
            except OSError:
                pass
            raise
    finally:
        if session.sampler is not None:
            session.sampler.stop()
        if connection is not None:
            connection.close()
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
        if crash_handle is not None:
            faulthandler.disable()
            crash_handle.close()
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
        lock_handle.close()


# ---------------------------------------------------------------------------
# Durable status retrieval (no session handle or stdout needed)
# ---------------------------------------------------------------------------


def _pid_alive(pid: int | None) -> bool | None:
    if not pid:
        return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def read_run_status(
    run_directory: Path, *, verify: bool = False, validator: Callable[..., dict[str, Any]] | None = None
) -> dict[str, Any]:
    """Summarize a run from its files alone; optionally re-validate every checkpoint."""
    paths = RunPaths(Path(run_directory))
    report: dict[str, Any] = {"run_directory": str(paths.root)}
    status = _read_json(paths.status) if paths.status.exists() else None
    report["status"] = status
    if status:
        updated = datetime.fromisoformat(status["updated_at"])
        report["heartbeat_age_seconds"] = (datetime.now(timezone.utc) - updated).total_seconds()
        report["recorded_pid_alive"] = _pid_alive(status.get("pid"))
        if status.get("state") in {"initializing", "running"} and report["recorded_pid_alive"] is False:
            report["interpretation"] = "process is gone but status says running: killed or hard-timeout exit; inspect crash_tracebacks.log and resume"
    lock_free = True
    if paths.lock.exists():
        with paths.lock.open("a+") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                lock_free = False
    report["session_lock_held"] = not lock_free
    report["failure_reports"] = sorted(path.name for path in paths.failures.glob("error-*.json")) if paths.failures.exists() else []
    report["marker_directories"] = (
        sorted(entry.name for entry in paths.draws.iterdir() if (entry / DRAW_MARKER_FILE).is_file()) if paths.draws.exists() else []
    )
    complete_verified = False
    if paths.complete_marker.exists() and paths.manifest.exists():
        complete = _read_json(paths.complete_marker)
        complete_verified = complete.get("manifest_sha256") == sha256_file(paths.manifest)
        report["run_complete"] = complete
    report["run_complete_verified"] = complete_verified
    if verify:
        identity = _read_json(paths.identity)
        valid, rejected = [], {}
        for name in report["marker_directories"]:
            draw_index = _parse_draw_directory(name)
            try:
                validate_draw_checkpoint(paths, draw_index, identity, validator)  # type: ignore[arg-type]
                valid.append(draw_index)
            except (CheckpointValidationError, IncompatibleRunError) as error:
                rejected[name] = str(error)
        report["verified_valid_draws"] = valid
        report["verified_rejected_draws"] = rejected
    return report
