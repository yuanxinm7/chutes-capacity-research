"""Host-level preflight checks the DuckDB runners themselves do not perform.

Used before each block of a long local or remote job (Step 5 B1b driver logic,
preserved here in tracked form).  Every reader is injectable for tests.  The
DuckDB ``memory_limit`` is a buffer-manager setting, not a process cap, and swap
is not treated as usable headroom: the gate uses *available* physical memory and
the kernel memory-pressure level.

macOS ``kern.memorystatus_vm_pressure_level``: 1 normal, 2 warn, 4 critical.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os
import re
import subprocess
import time
from typing import Any, Callable, Sequence

import psutil

CRITICAL_PRESSURE_LEVEL = 4


def _run(*args: str) -> str:
    try:
        return subprocess.run(args, capture_output=True, text=True, check=False, timeout=30).stdout
    except (OSError, subprocess.TimeoutExpired):
        return ""


def pressure_level() -> int | None:
    text = _run("sysctl", "-n", "kern.memorystatus_vm_pressure_level").strip()
    return int(text) if text.isdigit() else None


def swap_used_total_mib() -> tuple[float | None, float | None]:
    text = _run("sysctl", "-n", "vm.swapusage")
    used = re.search(r"used = ([\d.]+)M", text)
    total = re.search(r"total = ([\d.]+)M", text)
    return (float(used.group(1)) if used else None, float(total.group(1)) if total else None)


def on_ac_power() -> bool | None:
    text = _run("pmset", "-g", "batt")
    if not text:
        return None
    return "AC Power" in text


def background_received_bytes_per_second(window_seconds: float = 5.0) -> float:
    start = psutil.net_io_counters().bytes_recv
    time.sleep(window_seconds)
    return (psutil.net_io_counters().bytes_recv - start) / window_seconds


def matching_processes(patterns: Sequence[str], exclude_pid: int | None = None) -> list[str]:
    """Other processes whose command line contains a pattern (this process and its ancestors excluded)."""
    excluded = {exclude_pid, os.getpid()}
    try:
        excluded |= {parent.pid for parent in psutil.Process().parents()}
    except psutil.Error:
        pass
    found = []
    for process in psutil.process_iter(["pid", "cmdline", "name"]):
        try:
            if process.info["pid"] in excluded or "python" not in (process.info["name"] or "").lower():
                continue  # only interpreter processes can be job duplicates (not shells that mention the name)
            command = " ".join(process.info["cmdline"] or [])
        except (psutil.Error, TypeError):
            continue
        if any(pattern in command for pattern in patterns):
            found.append(f"{process.info['pid']} {command[:200]}")
    return found


@dataclass
class MachineGate:
    """Thresholds and injectable readers for :func:`check`."""

    min_available_bytes: int
    min_free_disk_bytes: int
    disk_path: str
    duplicate_patterns: Sequence[str] = ()
    exclude_pid: int | None = None
    max_background_received_bytes_per_second: float | None = None
    require_ac_power: bool = True
    pressure_reader: Callable[[], int | None] = pressure_level
    available_reader: Callable[[], int] = lambda: psutil.virtual_memory().available
    swap_reader: Callable[[], tuple[float | None, float | None]] = swap_used_total_mib
    ac_reader: Callable[[], bool | None] = on_ac_power
    disk_reader: Callable[[str], int] = lambda path: psutil.disk_usage(path).free
    network_reader: Callable[[], float] = background_received_bytes_per_second
    process_reader: Callable[[Sequence[str], int | None], list[str]] = matching_processes
    extra: dict[str, Any] = field(default_factory=dict)


def check(gate: MachineGate) -> tuple[dict[str, Any], list[str]]:
    """Return (recorded state, list of failed conditions); an empty list means proceed."""
    used, total = gate.swap_reader()
    state: dict[str, Any] = {
        "memory_pressure_level": gate.pressure_reader(),
        "available_bytes": int(gate.available_reader()),
        "swap_used_mib": used,
        "swap_total_mib": total,
        "ac_power": gate.ac_reader(),
        "free_disk_bytes": int(gate.disk_reader(gate.disk_path)),
        "duplicate_processes": gate.process_reader(gate.duplicate_patterns, gate.exclude_pid) if gate.duplicate_patterns else [],
        **gate.extra,
    }
    if gate.max_background_received_bytes_per_second is not None:
        state["background_received_bytes_per_second"] = gate.network_reader()
    failures = []
    if state["memory_pressure_level"] is not None and state["memory_pressure_level"] >= CRITICAL_PRESSURE_LEVEL:
        failures.append("system memory pressure is critical")
    if state["available_bytes"] < gate.min_available_bytes:
        failures.append(f"available memory {state['available_bytes']} < {gate.min_available_bytes}")
    if gate.require_ac_power and state["ac_power"] is not True:
        failures.append("not on AC power")
    if state["free_disk_bytes"] < gate.min_free_disk_bytes:
        failures.append(f"free disk {state['free_disk_bytes']} < {gate.min_free_disk_bytes}")
    if state["duplicate_processes"]:
        failures.append("a duplicate job process is running")
    if gate.max_background_received_bytes_per_second is not None and state["background_received_bytes_per_second"] > gate.max_background_received_bytes_per_second:
        failures.append("competing network traffic")
    return state, failures
