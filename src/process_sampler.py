"""External resource telemetry for one detached run process.

Independent of the runner's own sampler: it records, until the process
exits, the process RSS, the kernel memory-pressure level, available
physical memory, swap use and the size of the run's DuckDB temp directory.

    .venv/bin/python -m src.process_sampler <pid> <run_dir> <out_csv> [interval_seconds]
"""

from __future__ import annotations

import csv
from pathlib import Path
import sys
import time

import psutil

from src import machine_state

FIELDS = ("unix_time", "rss_bytes", "pressure_level", "available_bytes", "swap_used_mib", "temp_bytes")


def directory_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for entry in path.rglob("*"):
        try:
            if entry.is_file():
                total += entry.stat().st_size
        except OSError:
            pass
    return total


def sample(pid: int, run_dir: Path, out_csv: Path, interval: float = 2.0) -> int:
    """Append one row per interval while ``pid`` lives; returns the number of rows written."""
    rows = 0
    with out_csv.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(FIELDS)
        while psutil.pid_exists(pid):
            try:
                rss = psutil.Process(pid).memory_info().rss
            except psutil.Error:
                break
            used, _ = machine_state.swap_used_total_mib()
            writer.writerow([f"{time.time():.1f}", rss, machine_state.pressure_level(), psutil.virtual_memory().available,
                             used, directory_bytes(run_dir / "duckdb-temp")])
            handle.flush()
            rows += 1
            time.sleep(interval)
    return rows


def summarize(csv_path: Path) -> dict[str, float]:
    """Peaks and minima of a telemetry file."""
    with csv_path.open() as handle:
        data = list(csv.DictReader(handle))
    if not data:
        return {"samples": 0}
    column = lambda name: [float(row[name]) for row in data]  # noqa: E731
    return {
        "samples": len(data),
        "duration_seconds": column("unix_time")[-1] - column("unix_time")[0],
        "peak_rss_bytes": max(column("rss_bytes")),
        "max_pressure_level": max(column("pressure_level")),
        "min_available_bytes": min(column("available_bytes")),
        "max_swap_used_mib": max(column("swap_used_mib")),
        "peak_temp_bytes": max(column("temp_bytes")),
    }


if __name__ == "__main__":
    arguments = sys.argv[1:]
    if len(arguments) not in (3, 4):
        raise SystemExit(__doc__)
    sample(int(arguments[0]), Path(arguments[1]), Path(arguments[2]), float(arguments[3]) if len(arguments) == 4 else 2.0)
