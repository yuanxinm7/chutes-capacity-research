"""Step 10A: run the read-only latency diagnostics, one aggregation pass per immutable source block.

Usage: .venv/bin/python scripts/run_step_10a_latency.py R1 R3 R4 [R2_W1 R2_W2 R2_W3]

Outputs (Git-excluded): outputs/step_10a_latency/<window>/<block>.parquet (small count tables),
<block>.json (scope, resources, conservation checks), bands.parquet.  Completed blocks are reused.
Safeguards: AC power, >= 2.5 GiB available memory, pressure not critical, disk headroom, no duplicate
job, DuckDB 1 thread / 2 GB / 30 GB temp, RSS review 4 GiB and hard stop 6 GiB, 2 h block timeout.
"""

from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace

import duckdb
import psutil
import pyarrow as pa
import pyarrow.compute  # noqa: F401  (registers pa.compute)
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import latency_diagnostics as ld  # noqa: E402
from src import machine_state  # noqa: E402
from src.checkpointed_rotation import atomic_write_json, sha256_file  # noqa: E402
from src.round2_filtering import _Monitor  # noqa: E402

OUT = ROOT / "outputs" / "step_10a_latency"
CHUTE = "154ad01c-a431-5744-83c8-651215124360"
CHUTE_TEE = "0df3133d-c477-56d2-b4db-f2093bb150a1"
R2X = ROOT / "outputs/step_5_round2_extract/round2_42day_20261206/blocks"
R2B = ROOT / "outputs/step_5_round2_b2/round2_42day_b2_20261206/blocks"
GDC = ROOT / "outputs/step_6_gate_c/acquisition"
GDF = ROOT / "outputs/step_6_gate_d/filtering"
D = datetime.fromisoformat


def _blocks(window: str, rnd: int, chute: str, src_dir: Path, deriv_dir: Path, ids: list[str]):
    out = []
    for b in ids:
        man = json.loads((src_dir / b / "manifest.json").read_text())["block"]
        out.append((ld.SourceBlock(window, b, str(src_dir / b / "source.parquet"), chute, rnd,
                                   D(man["start_inclusive"]), D(man["end_exclusive"])),
                    deriv_dir / b / "primary_cap_131072_account_minute_tokens.parquet",
                    deriv_dir / b / "offered_account_minute_demand.parquet"))
    return out


def windows() -> dict[str, list]:
    r1 = ld.SourceBlock("R1", "full", str(ROOT / "outputs/step_2_deepseek_v3_0324_request_level_source.parquet"),
                        CHUTE, 1, D("1970-01-29"), D("1970-02-12"))
    return {
        "R1": [(r1, ROOT / "outputs/step_2_deepseek_v3_0324_primary_cap_131072_account_minute_tokens.parquet",
                ROOT / "outputs/step_2_deepseek_v3_0324_offered_account_minute_demand.parquet")],
        "R3": _blocks("R3", 3, CHUTE, GDC / "round_3/blocks", GDF / "round_3/blocks", ["b1", "b2"]),
        "R4": _blocks("R4", 4, CHUTE_TEE, GDC / "round_4/blocks", GDF / "round_4/blocks", ["b1", "b2"]),
        "R2_W1": _blocks("R2_W1", 2, CHUTE, R2X, R2B, ["b1", "b2"]),
        "R2_W2": _blocks("R2_W2", 2, CHUTE, R2X, R2B, ["b3", "b4"]),
        "R2_W3": _blocks("R2_W3", 2, CHUTE, R2X, R2B, ["b5", "b6"]),
    }


def connect(temp: Path) -> duckdb.DuckDBPyConnection:
    temp.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET temp_directory = ?", [str(temp)])
    con.execute("SET max_temp_directory_size = '30GB'")
    con.execute("SET preserve_insertion_order = false")
    return con


def _in_list(paths) -> str:
    return "[" + ", ".join("'" + str(p).replace("'", "''") + "'" for p in paths) + "]"


def build_bands(con, entries) -> pa.Table:
    start, end = entries[0][0].start, entries[-1][0].end
    prim = _in_list([e[1] for e in entries])
    rows = con.execute(f"""SELECT minute_start, sum(it_tokens_sum), sum(ot_tokens_sum) FROM read_parquet({prim})
                           WHERE minute_start >= ? AND minute_start < ? GROUP BY 1""", [start, end]).fetchall()
    tot = {m: (float(i), float(o)) for m, i, o in rows}
    grid = ld.minute_grid(start, end)
    if set(tot) - set(grid):
        raise RuntimeError("derivative minutes outside the window grid")
    vin = [tot.get(m, (0.0, 0.0))[0] for m in grid]
    vout = [tot.get(m, (0.0, 0.0))[1] for m in grid]
    bi, bo = ld.assign_bands(grid, vin), ld.assign_bands(grid, vout)
    return pa.table({"minute": pa.array(grid, pa.timestamp("us")), "input_tokens": vin, "output_tokens": vout,
                     "band_in": [bi[m] for m in grid], "band_out": [bo[m] for m in grid]})


def gate(min_disk: int) -> tuple[dict, list[str]]:
    return machine_state.check(machine_state.MachineGate(
        min_available_bytes=int(2.5 * 2**30), min_free_disk_bytes=min_disk, disk_path=str(ROOT),
        duplicate_patterns=["run_step_10a_latency"], require_ac_power=True))


def run_block(con, block: ld.SourceBlock, prim: Path, offered: Path, wdir: Path) -> dict:
    out_parquet, out_json = wdir / f"{block.block_id}.parquet", wdir / f"{block.block_id}.json"
    if out_json.exists() and out_parquet.exists():
        rec = json.loads(out_json.read_text())
        if rec.get("complete") and rec.get("parquet_sha256") == sha256_file(out_parquet):
            print(f"{block.window}/{block.block_id}: reuse completed block", flush=True)
            return rec
    state, failed = gate(40 * 10**9)
    if failed:
        raise SystemExit(f"machine gate failed before {block.window}/{block.block_id}: {failed} {state}")
    temp = OUT / "duckdb-temp"
    cfg = SimpleNamespace(rss_reader=lambda: psutil.Process().memory_info().rss, pressure_reader=machine_state.pressure_level,
                          rss_hard_bytes=6 * 2**30, temp_hard_bytes=30_000_000_000, block_timeout_seconds=7200.0,
                          sample_interval_seconds=1.0)
    mon = _Monitor(cfg, temp)
    mon.connection = con
    sql = ld.block_query(f"read_parquet('{block.path}')", block.chute_id, block.rehash_round, block.start, block.end, "bands")
    t0 = time.monotonic()
    mon.start()
    try:
        table = con.execute(sql).to_arrow_table()
    finally:
        res = mon.stop()
    if mon.reason:
        raise SystemExit(f"resource stop in {block.window}/{block.block_id}: {mon.reason}")
    elapsed = time.monotonic() - t0
    names = ld.grouping_ids()
    gids = table.column("gid").to_pylist()
    unknown = set(gids) - set(names)
    if unknown:
        raise RuntimeError(f"unexpected grouping ids {unknown}")
    table = table.append_column("set", pa.array([names[g] for g in gids]))
    # conservation against the existing validated derivatives (same scope, same predicates)
    avail = table.filter(pa.compute.equal(table.column("set"), "availability"))
    offered_n = int(pa.compute.sum(avail.column("n")).as_py())
    included_n = int(pa.compute.sum(avail.filter(pa.compute.equal(avail.column("pop"), "included")).column("n")).as_py())
    exp_off = con.execute(f"SELECT sum(offered_request_count) FROM read_parquet('{offered}') WHERE minute_start >= ? AND minute_start < ?",
                          [block.start, block.end]).fetchone()[0]
    exp_inc = con.execute(f"SELECT sum(request_count) FROM read_parquet('{prim}') WHERE minute_start >= ? AND minute_start < ?",
                          [block.start, block.end]).fetchone()[0]
    checks = {"offered_rows": offered_n, "offered_derivative": int(exp_off), "included_rows": included_n,
              "primary_derivative": int(exp_inc)}
    # every grouping set must sum to the same scoped row count (tpot set covers all rows via tpot_bin NA)
    for name in ld.GROUPING_SETS:
        sub = table.filter(pa.compute.equal(table.column("set"), name))
        checks[f"sum_{name}"] = int(pa.compute.sum(sub.column("n")).as_py())
    ok = (offered_n == exp_off and included_n == exp_inc and all(checks[f"sum_{n}"] == offered_n for n in ld.GROUPING_SETS))
    if not ok:
        raise RuntimeError(f"conservation failed {block.window}/{block.block_id}: {checks}")
    tmp = out_parquet.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp)
    os.replace(tmp, out_parquet)
    rec = {"complete": True, "window": block.window, "block": block.block_id, "source": block.path,
           "source_size_bytes": os.path.getsize(block.path), "chute_id": block.chute_id, "rehash_round": block.rehash_round,
           "start": block.start.isoformat(), "end": block.end.isoformat(), "elapsed_seconds": elapsed, "resources": res,
           "machine_state_before": state, "checks": checks, "rows_out": table.num_rows,
           "parquet_sha256": sha256_file(out_parquet), "implementation_sha256": sha256_file(ROOT / "src/latency_diagnostics.py")}
    atomic_write_json(out_json, rec)
    print(f"{block.window}/{block.block_id}: {offered_n:,} rows in {elapsed:.0f} s, peak RSS {res['measured_lifetime_peak_rss_bytes']/2**30:.2f} GiB, "
          f"temp {res['sampled_peak_duckdb_temp_bytes']/1e9:.2f} GB, pressure {res['sampled_peak_memory_pressure_level']}", flush=True)
    return rec


def main(names: list[str]) -> None:
    ws = windows()
    for name in names:
        entries = ws[name]
        wdir = OUT / name
        wdir.mkdir(parents=True, exist_ok=True)
        con = connect(OUT / "duckdb-temp")
        bands = build_bands(con, entries)
        pq.write_table(bands, wdir / "bands.parquet")
        con.register("bands_arrow", bands)
        con.execute("CREATE OR REPLACE TEMP TABLE bands AS SELECT minute, band_in, band_out FROM bands_arrow")
        for block, prim, offered in entries:
            src_size = os.path.getsize(block.path)
            run_block(con, block, prim, offered, wdir)
            if os.path.getsize(block.path) != src_size:
                raise RuntimeError("source size changed")
        con.close()


if __name__ == "__main__":
    main(sys.argv[1:] or ["R1", "R3", "R4"])
