"""Step 10A: summarize the latency count tables (outputs/step_10a_latency/<window>/*.parquet).

Writes outputs/step_10a_latency/analysis/{summary.json, tables.md}.  Reads only the small count tables.
Usage: .venv/bin/python scripts/analyze_step_10a_latency.py [windows...]
"""

from __future__ import annotations

from collections import defaultdict
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src import latency_diagnostics as ld  # noqa: E402

OUT = ROOT / "outputs" / "step_10a_latency"
ALL = ["R1", "R3", "R4", "R2_W1", "R2_W2", "R2_W3"]
INC = "included"


def load(window: str) -> list[dict] | None:
    wdir = OUT / window
    blocks = sorted(p for p in wdir.glob("*.parquet") if p.name != "bands.parquet")
    if not blocks:
        return None
    for p in blocks:
        rec = json.loads(p.with_suffix(".json").read_text())
        assert rec["complete"], p
    rows = []
    for p in blocks:
        rows += pq.read_table(p).to_pylist()
    return rows


def agg(rows, set_name, keys, where=None, value="n"):
    out = defaultdict(int)
    for r in rows:
        if r["set"] != set_name or (where and not where(r)):
            continue
        out[tuple(r[k] for k in keys)] += r[value]
    return dict(out)


def hists(rows, set_name, cell_keys, bin_key, where=None):
    h: dict[tuple, dict[int, int]] = defaultdict(lambda: defaultdict(int))
    for r in rows:
        if r["set"] != set_name or r[bin_key] == ld.NA_BIN or (where and not where(r)):
            continue
        h[tuple(r[k] for k in cell_keys)][r[bin_key]] += r["n"]
    return h


def merge(hs):
    m = defaultdict(int)
    for h in hs:
        for b, c in h.items():
            m[b] += c
    return m


def q(h):
    return ld.hist_quantiles(h)


def pct(a, b):
    return None if not b else 100.0 * a / b


def window_summary(rows):
    S: dict = {}
    av = lambda **kw: sum(n for k, n in agg(rows, "availability", list(kw)).items() if k == tuple(kw.values()))  # noqa: E731
    total = sum(agg(rows, "availability", ["cls"]).values())
    S["offered"] = total
    S["by_class"] = {c: n for (c,), n in agg(rows, "availability", ["cls"]).items()}
    S["by_population"] = {p: n for (p,), n in agg(rows, "availability", ["pop"]).items()}
    # status tables
    S["ttft_status_by_class_pop"] = {f"{c}|{p}|{s}": n for (c, p, s), n in agg(rows, "availability", ["cls", "pop", "ttft_st"]).items()}
    S["duration_status_by_class_pop"] = {f"{c}|{p}|{s}": n for (c, p, s), n in agg(rows, "availability", ["cls", "pop", "dur_st"]).items()}
    S["consistency_by_class_pop"] = {f"{c}|{p}|{s}": n for (c, p, s), n in agg(rows, "availability", ["cls", "pop", "cons"]).items()}
    S["tpot_reason"] = {r: n for (r,), n in agg(rows, "availability", ["tpot_reason"]).items()}
    S["by_band_in"] = {f"{b}|{c}|{p}|{t}|{d}": n for (b, c, p, t, d), n in agg(rows, "availability", ["band_in", "cls", "pop", "ttft_st", "dur_st"]).items()}
    S["by_band_out"] = {f"{b}|{c}|{p}|{t}|{d}": n for (b, c, p, t, d), n in agg(rows, "availability_band_out", ["band_out", "cls", "pop", "ttft_st", "dur_st"]).items()}
    S["by_ib_ob_class_pop"] = {f"{i}|{o}|{c}|{p}": n for (i, o, c, p), n in agg(rows, "availability", ["ib", "ob", "cls", "pop"]).items()}
    # TTFT: stream, primary
    st = lambda r: r["cls"] == "stream" and r["pop"] == INC  # noqa: E731
    th = hists(rows, "ttft_hist", ["ib", "band_in"], "ttft_bin", st)
    S["ttft_by_ib"] = {ib: q(merge(h for (i, _), h in th.items() if i == ib)) for ib in ld.INPUT_BUCKETS}
    S["ttft_all"] = q(merge(th.values()))
    S["ttft_by_band_in"] = {b: q(merge(h for (_, bb), h in th.items() if bb == b)) for b in ld.BANDS}
    S["ttft_by_band_in_ib"] = {f"{b}|{ib}": q(th.get((ib, b), {})) for b in ld.BANDS for ib in ld.INPUT_BUCKETS}
    tho = hists(rows, "ttft_hist_band_out", ["ib", "band_out"], "ttft_bin", st)
    S["ttft_by_band_out"] = {b: q(merge(h for (_, bb), h in tho.items() if bb == b)) for b in ld.BANDS}
    # TTFT on non-primary streaming rows (delivered service of excluded requests)
    S["ttft_stream_nonprimary"] = q(merge(hists(rows, "ttft_hist", ["pop"], "ttft_bin", lambda r: r["cls"] == "stream" and r["pop"] != INC).values()))
    S["ttft_nonstream_any"] = q(merge(hists(rows, "ttft_hist", ["pop"], "ttft_bin", lambda r: r["cls"] == "nonstream").values()))
    # duration
    for cls in ("stream", "nonstream"):
        dh = hists(rows, "duration_hist", ["ib", "ob", "band_in"], "dur_bin", lambda r, c=cls: r["cls"] == c and r["pop"] == INC)
        S[f"duration_{cls}_all"] = q(merge(dh.values()))
        S[f"duration_{cls}_by_ib"] = {ib: q(merge(h for (i, _, _), h in dh.items() if i == ib)) for ib in ld.INPUT_BUCKETS}
        S[f"duration_{cls}_by_ob"] = {ob: q(merge(h for (_, o, _), h in dh.items() if o == ob)) for ob in ld.OUTPUT_BUCKETS}
        S[f"duration_{cls}_by_band_in"] = {b: q(merge(h for (_, _, bb), h in dh.items() if bb == b)) for b in ld.BANDS}
    S["duration_missing_tokens"] = q(merge(hists(rows, "duration_hist", ["cls"], "dur_bin", lambda r: r["pop"] == "missing_it_or_ot").values()))
    # TPOT
    tp = hists(rows, "tpot_hist", ["ib", "ob", "band_in"], "tpot_bin")
    S["tpot_all"] = q(merge(tp.values()))
    S["tpot_by_ib"] = {ib: q(merge(h for (i, _, _), h in tp.items() if i == ib)) for ib in ld.INPUT_BUCKETS}
    S["tpot_by_ob"] = {ob: q(merge(h for (_, o, _), h in tp.items() if o == ob)) for ob in ld.OUTPUT_BUCKETS}
    S["tpot_by_band_in"] = {b: q(merge(h for (_, _, bb), h in tp.items() if bb == b)) for b in ld.BANDS}
    S["tpot_by_band_in_ob"] = {f"{b}|{ob}": q(merge(h for (_, o, bb), h in tp.items() if bb == b and o == ob)) for b in ld.BANDS for ob in ld.OUTPUT_BUCKETS}
    # excess of TTFT over duration
    S["ttft_excess"] = q(merge(hists(rows, "excess_hist", ["cls"], "excess_bin").values()))
    return S, th, tp, rows


def cell_hists_ttft(rows):
    return {ib: dict(merge(h for (i, _), h in hists(rows, "ttft_hist", ["ib", "band_in"], "ttft_bin",
                                                     lambda r: r["cls"] == "stream" and r["pop"] == INC).items() if i == ib))
            for ib in ld.INPUT_BUCKETS}


def cell_hists_2d(rows, set_name, bin_key, where):
    h = hists(rows, set_name, ["ib", "ob"], bin_key, where)
    return {f"{i}|{o}": dict(v) for (i, o), v in h.items()}


def standardized(ref_rows, rows_by_window):
    st = lambda r: r["cls"] == "stream" and r["pop"] == INC  # noqa: E731
    # reference composition = R1 eligible-measurement composition of each metric
    ref_ttft = {k: sum(v.values()) for k, v in cell_hists_ttft(ref_rows).items()}
    ref_dur = {k: sum(v.values()) for k, v in cell_hists_2d(ref_rows, "duration_hist", "dur_bin", st).items()}
    ref_tp = {k: sum(v.values()) for k, v in cell_hists_2d(ref_rows, "tpot_hist", "tpot_bin", None).items()}
    out = {}
    for w, rows in rows_by_window.items():
        out[w] = {
            "ttft_std_to_R1_prompt_mix": ld.mixture_quantiles(cell_hists_ttft(rows), ref_ttft),
            "duration_stream_std_to_R1_ioxo_mix": ld.mixture_quantiles(cell_hists_2d(rows, "duration_hist", "dur_bin", st), ref_dur),
            "tpot_std_to_R1_ioxo_mix": ld.mixture_quantiles(cell_hists_2d(rows, "tpot_hist", "tpot_bin", None), ref_tp),
        }
    return out


def fmt(x, unit="s"):
    if x is None:
        return "—"
    if unit == "ms":
        return f"{1000 * x:.0f}" if x >= 0.1 else f"{1000 * x:.1f}"
    return f"{x:.2f}" if x < 100 else f"{x:.0f}"


def qrow(label, d, unit="s"):
    flag = " ⚠" if d.get("n", 0) and d["n"] < 100 else ""
    return f"| {label} | {d.get('n', 0):,}{flag} | " + " | ".join(fmt(d.get(k), unit) for k in ("p50", "p90", "p95", "p99")) + " |"


def tables(summ, std, windows):
    L = ["# Step 10A latency diagnostics (generated)", "",
         "Quantiles are histogram order statistics (bin upper edge; exact value ≤ 2.3% below). ⚠ = n < 100.", ""]
    for w in windows:
        S = summ[w]
        L += [f"## {w}", "", f"Offered invocations: {S['offered']:,}; classes {S['by_class']}; populations {S['by_population']}", ""]
        hdr = "| Cell | n | p50 | p90 | p95 | p99 |\n|---|---:|---:|---:|---:|---:|"
        L += ["**TTFT (s), streaming primary workload, by prompt bucket**", "", hdr, qrow("all", S["ttft_all"])]
        L += [qrow(ld.INPUT_LABELS[ib], S["ttft_by_ib"][ib]) for ib in ld.INPUT_BUCKETS if S["ttft_by_ib"][ib]["n"]]
        L += ["", "**TTFT (s) by demand band (input-ranked / output-ranked)**", "", hdr]
        L += [qrow(f"{b} (input)", S["ttft_by_band_in"][b]) for b in ld.BANDS]
        L += [qrow(f"{b} (output)", S["ttft_by_band_out"][b]) for b in ld.BANDS]
        L += ["", "**TTFT (s), 1,024–4,095 and 4,096–16,383 prompts, by input-ranked band**", "", hdr]
        L += [qrow(f"{b} {ld.INPUT_LABELS[ib]}", S["ttft_by_band_in_ib"][f"{b}|{ib}"]) for ib in ("i1", "i2") for b in ld.BANDS]
        for cls in ("stream", "nonstream"):
            L += ["", f"**Invocation duration (s), {cls} primary workload**", "", hdr, qrow("all", S[f"duration_{cls}_all"])]
            L += [qrow("in " + ld.INPUT_LABELS[ib], S[f"duration_{cls}_by_ib"][ib]) for ib in ld.INPUT_BUCKETS if S[f"duration_{cls}_by_ib"][ib]["n"]]
            L += [qrow("out " + ld.OUTPUT_LABELS[ob], S[f"duration_{cls}_by_ob"][ob]) for ob in ld.OUTPUT_BUCKETS if S[f"duration_{cls}_by_ob"][ob]["n"]]
            L += [qrow(f"band {b}", S[f"duration_{cls}_by_band_in"][b]) for b in ld.BANDS]
        L += ["", "**TPOT proxy (ms/token), eligible streaming primary workload**", "", hdr, qrow("all", S["tpot_all"], "ms")]
        L += [qrow("in " + ld.INPUT_LABELS[ib], S["tpot_by_ib"][ib], "ms") for ib in ld.INPUT_BUCKETS if S["tpot_by_ib"][ib]["n"]]
        L += [qrow("out " + ld.OUTPUT_LABELS[ob], S["tpot_by_ob"][ob], "ms") for ob in ld.OUTPUT_BUCKETS if S["tpot_by_ob"][ob]["n"]]
        L += [qrow(f"band {b}", S["tpot_by_band_in"][b], "ms") for b in ld.BANDS]
        L += ["", f"TPOT eligibility: {S['tpot_reason']}", "", f"TTFT − duration excess (s) where TTFT > duration: {S['ttft_excess']}", ""]
    L += ["## Length-standardized to R1 composition", "", "| Window | TTFT p50 | p90 | p95 | p99 | dropped | Duration p50 | p95 | TPOT p50 (ms) | p90 | p95 | p99 | dropped |",
          "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for w, d in std.items():
        t, du, tp = d["ttft_std_to_R1_prompt_mix"], d["duration_stream_std_to_R1_ioxo_mix"], d["tpot_std_to_R1_ioxo_mix"]
        L.append(f"| {w} | {fmt(t['p50'])} | {fmt(t['p90'])} | {fmt(t['p95'])} | {fmt(t['p99'])} | {t['dropped_reference_weight']:.4f} | "
                 f"{fmt(du['p50'])} | {fmt(du['p95'])} | {fmt(tp['p50'], 'ms')} | {fmt(tp['p90'], 'ms')} | {fmt(tp['p95'], 'ms')} | {fmt(tp['p99'], 'ms')} | {tp['dropped_reference_weight']:.4f} |")
    return "\n".join(L) + "\n"


def main(windows):
    summ, rows_by = {}, {}
    for w in windows:
        rows = load(w)
        if rows is None:
            continue
        summ[w], _, _, rows_by[w] = window_summary(rows)
    std = standardized(rows_by["R1"], rows_by) if "R1" in rows_by else {}
    (OUT / "analysis").mkdir(parents=True, exist_ok=True)
    (OUT / "analysis" / "summary.json").write_text(json.dumps({"windows": summ, "standardized": std}, indent=1, default=str))
    (OUT / "analysis" / "tables.md").write_text(tables(summ, std, list(summ)))
    print("windows summarized:", list(summ))


if __name__ == "__main__":
    main(sys.argv[1:] or ALL)
