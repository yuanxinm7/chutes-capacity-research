"""Synthetic tests for the budgeted sequential Gate A runner (no network).

Synthetic Parquet shards with real footers are served by an in-memory fake that
imitates the pinned ``resolve`` redirect to a CDN host and 206 range responses.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
import os
import shutil
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import gate_a_inspection as ga
from src import round_discovery as rd

T0 = datetime(1970, 1, 1)
H = timedelta(hours=1)
D = timedelta(days=1)
REPO, REV = "example/data", "a" * 40
CDN = "us.aws.cdn.hf.co"


def write_shard(path: Path, row_groups):
    """Each row group: (min_ts, max_ts, round_at_min, round_at_max); two rows per group."""
    ts, rounds = [], []
    for start, end, r0, r1 in row_groups:
        ts += [start, end]
        rounds += [r0, r1]
    n = len(ts)
    table = pa.table({
        "user_id": pa.array([f"u{i % 3}" for i in range(n)]),
        "chute_id": pa.array(["c"] * n),
        "rehash_round": pa.array(rounds, type=pa.int32()),
        "started_at": pa.array(ts, type=pa.timestamp("us")),
    })
    pq.write_table(table, path, row_group_size=2, compression="zstd")
    return path.read_bytes()


class Resp:
    def __init__(self, status, headers, body=b"", url=""):
        self.status, self.headers, self.body, self.url = status, headers, body, url
        self.pos, self.read_calls, self.closed = 0, 0, False

    def getcode(self):
        return self.status

    def read(self, n=-1):
        self.read_calls += 1
        n = len(self.body) - self.pos if n is None or n < 0 else n
        chunk = self.body[self.pos:self.pos + n]
        self.pos += len(chunk)
        return chunk

    def close(self):
        self.closed = True


class FakeHub:
    def __init__(self, files: dict[str, bytes]):
        self.files = files
        self.log: list[tuple[str, str, str | None]] = []
        self.responses: list[Resp] = []
        self.mode: dict[str, str] = {}
        self.fail_on: set[str] = set()
        self.omit_from_paths_info: set[str] = set()

    def __call__(self, request):
        url, method, rng = request.full_url, request.get_method(), request.get_header("Range")
        host, path = urlsplit(url).hostname, urlsplit(url).path
        self.log.append((method, host, rng))
        if method == "POST":
            info = [{"path": p, "type": "file", "size": len(b), "lfs": {"oid": "f" * 64}}
                    for p, b in self.files.items() if p not in self.omit_from_paths_info]
            body = json.dumps(info).encode()
            r = Resp(200, {"Content-Length": str(len(body))}, body, url)
        else:
            file_path = path.split(f"/resolve/{REV}/")[-1] if host == "huggingface.co" else path.lstrip("/")
            if file_path in self.fail_on:
                raise ConnectionResetError("simulated interruption")
            if host == "huggingface.co":
                target = "evil.example.com" if self.mode.get("redirect") == "evil" else CDN
                r = Resp(302, {"Location": f"https://{target}/{file_path}?Signature=secret"}, b"redirect body", url)
            else:
                data = self.files[file_path]
                start, end = (int(x) for x in rng.removeprefix("bytes=").split("-"))
                body = data[start:end + 1]
                if self.mode.get("range") == "full":
                    r = Resp(200, {"Content-Length": str(len(data))}, data, url)
                elif self.mode.get("range") == "bad_content_range":
                    r = Resp(206, {"Content-Range": f"bytes 0-{len(body) - 1}/{len(data)}", "Content-Length": str(len(body))}, body, url)
                else:
                    r = Resp(206, {"Content-Range": f"bytes {start}-{end}/{len(data)}", "Content-Length": str(len(body))}, body, url)
        self.responses.append(r)
        return r


LIMITS = {
    "max_cumulative_response_body_bytes": 8_000_000,
    "max_application_requests": 65,
    "footer_review_bytes": 262_144,
    "footer_cap_bytes": 1_048_576,
    "paths_info_max_body_bytes": 65_536,
    "max_redirect_hops_per_request": 1,
    "max_redirect_hops_total": 64,
    "allowed_request_hosts": ["huggingface.co"],
    "allowed_redirect_hosts": [CDN],
    "http_timeout_seconds": 5,
    "automatic_retries": 0,
}

# Shard layout: anchor shard 0 (round 2), then planned shards 1..5.
LAYOUT = {
    0: [(T0 + i * D, T0 + (i + 1) * D - timedelta(seconds=1), 2, 2) for i in range(2)],
    1: [(T0 + 2 * D, T0 + 2 * D + 3 * H, 2, 3), (T0 + 2 * D + 4 * H, T0 + 3 * D, 3, 3)],
    2: [(T0 + 3 * D + timedelta(seconds=1), T0 + 4 * D, 3, 3), (T0 + 4 * D + H, T0 + 5 * D, 3, 4)],
    3: [(T0 + 5 * D + H, T0 + 6 * D, 4, 4), (T0 + 6 * D + H, T0 + 6 * D + 2 * H, 4, 5)],
    4: [(T0 + 6 * D + 3 * H, T0 + 7 * D, 5, 5)],
    5: [(T0 + 7 * D + H, T0 + 8 * D, 5, 5)],
}


def _manifest_for(index, data):
    hub = FakeHub({ga.shard_path(index): data})
    from src.dataset_catalog import map_shard_row_groups, read_remote_parquet_metadata

    def reader(url, size, *, max_footer_bytes):
        return read_remote_parquet_metadata(url, size, max_footer_bytes=max_footer_bytes,
                                            urlopen_fn=lambda req: hub(type(req)(f"https://{CDN}/{ga.shard_path(index)}", headers={"Range": req.get_header("Range")})))

    captured = {}

    def capture(url, size, *, max_footer_bytes):
        captured["m"] = reader(url, size, max_footer_bytes=max_footer_bytes)
        return captured["m"]

    mapping = map_shard_row_groups("https://x/y", len(data), metadata_reader=capture)
    md = captured["m"].metadata
    return {
        "shard": index, "path": ga.shard_path(index), "file_size": len(data), "footer_bytes": captured["m"].footer_bytes,
        "schema": str(md.schema.to_arrow_schema()),
        "row_groups": [{"index": r.index, "num_rows": r.num_rows,
                        "started_at_min": r.started_at_min.isoformat(sep=" "), "started_at_max": r.started_at_max.isoformat(sep=" "),
                        "rehash_round_min": r.rehash_round_min, "rehash_round_max": r.rehash_round_max,
                        "null_counts": r.null_counts, "compressed_column_sizes": r.compressed_column_sizes}
                       for r in mapping.row_groups],
    }


@pytest.fixture
def world(tmp_path):
    files = {}
    for index, groups in LAYOUT.items():
        files[ga.shard_path(index)] = write_shard(tmp_path / f"s{index}.parquet", groups)
    root = tmp_path / "root"
    (root / "outputs").mkdir(parents=True)
    for name in ga.FINGERPRINTED_FILES:
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ga.REPOSITORY / name, root / name)
    manifest = {"shards": [_manifest_for(0, files[ga.shard_path(0)])]}
    (root / "outputs" / "anchor.json").write_text(json.dumps(manifest))
    anchors = [{"path": "outputs/anchor.json", "sha256": ga.sha256_file(root / "outputs" / "anchor.json")}]
    hub = FakeHub({p: b for p, b in files.items() if p != ga.shard_path(0)})

    def make_plan(shards=range(1, 6), limits=None):
        return ga.build_plan(repository=REPO, revision=REV, shards=shards, anchor_manifests=anchors,
                             limits={**LIMITS, **(limits or {})}, target_rounds=[3, 4], run_directory="outputs/run", root=root)

    return {"root": root, "hub": hub, "make_plan": make_plan, "run_dir": root / "outputs" / "run"}


def _run(world, plan, **kw):
    return ga.run_gate_a(plan, "sha", world["run_dir"], open_request=world["hub"], root=world["root"], **kw)


def test_sequential_stop_after_round4_end_and_durable_logging(world):
    plan = world["make_plan"]()
    status = _run(world, plan)
    # Shard 3 ends with a mixed 4/5 group (not a stop); shard 4 is wholly round 5 (stop); shard 5 never read.
    assert status["shards_inspected"] == [1, 2, 3, 4]
    assert "s04:rg000" in status["stop_reason"]
    hub_paths = {rng for _, host, rng in world["hub"].log}
    assert all(host != CDN or rng for _, host, rng in world["hub"].log)
    assert status["counters"]["application_requests"] == 1 + 2 * 4
    assert status["counters"]["redirect_hops"] == 2 * 4
    # Redirect bodies are never read.
    assert all(r.read_calls == 0 for r in world["hub"].responses if r.status == 302)
    journal = ga.Journal(world["run_dir"] / "http_journal.jsonl").events()
    kinds = [e["event"] for e in journal]
    assert kinds.count("request_started") == kinds.count("exchange_completed") == 9
    assert not any("Signature" in json.dumps(e) for e in journal)  # signed query strings never persisted
    body = sum(e["body_bytes_read"] for e in journal if e["event"] == "exchange_completed")
    assert body == status["counters"]["body_bytes"]
    for index in (1, 2, 3, 4):
        record = json.loads((world["run_dir"] / "shards" / f"shard_{index:02d}.json").read_text())
        assert record["record_sha256"]
    analysis = ga.analyze(plan, world["run_dir"], world["root"])
    assert analysis["observed_round_values"] == [2, 3, 4, 5]
    assert analysis["rounds"]["4"]["end_transition"]["round_end_established"] is True
    assert analysis["windows"]["3"]["status"] == "insufficient_length"


def test_dataset_end_inspects_every_planned_shard(world):
    plan = world["make_plan"](shards=range(1, 3))
    status = _run(world, plan)
    assert status["shards_inspected"] == [1, 2]
    assert "final planned shard" in status["stop_reason"]


def test_body_budget_is_enforced_before_sending(world):
    plan = world["make_plan"]()
    plan["limits"]["max_cumulative_response_body_bytes"] = 3000
    with pytest.raises(ga.BudgetExceeded):
        _run(world, plan)
    status = json.loads((world["run_dir"] / "run_status.json").read_text())
    assert status["state"] == "stopped" and status["stop_kind"] == "budget"
    assert status["counters"]["body_bytes"] <= 3000


def test_request_budget_is_enforced_before_sending(world):
    plan = world["make_plan"](shards=range(1, 2))
    plan["limits"]["max_application_requests"] = 2
    with pytest.raises(ga.BudgetExceeded):
        _run(world, plan)
    assert len([1 for m, h, _ in world["hub"].log if h == "huggingface.co"]) == 2


def test_streaming_cap_on_paths_info_without_content_length(world):
    plan = world["make_plan"]()
    hub = world["hub"]
    original = hub.__call__

    def no_length(request):
        r = original(request)
        if request.get_method() == "POST":
            r.headers = {}
        return r

    plan["limits"]["max_cumulative_response_body_bytes"] = 50
    with pytest.raises(ga.BudgetExceeded):
        ga.run_gate_a(plan, "sha", world["run_dir"], open_request=no_length, root=world["root"])
    events = ga.Journal(world["run_dir"] / "http_journal.jsonl").events()
    terminal = [e for e in events if e["event"] in ("exchange_failed", "exchange_completed")]
    assert len(terminal) == 1 and terminal[0]["event"] == "exchange_failed"  # one terminal record per exchange
    assert terminal[0]["body_bytes_read"] <= 51  # at most one byte beyond the budget, then stop
    assert ga.Counters.from_journal(events).body_bytes == terminal[0]["body_bytes_read"]


def test_full_file_response_is_rejected_without_reading_body(world):
    world["hub"].mode["range"] = "full"
    with pytest.raises(ga.NetworkAnomaly):
        _run(world, world["make_plan"]())
    full = [r for r in world["hub"].responses if r.status == 200 and r.headers.get("Content-Length") and r.body[:4] == b"PAR1"]
    assert full and all(r.read_calls == 0 for r in full)


def test_incompatible_content_range_is_rejected_by_the_validated_reader(world):
    world["hub"].mode["range"] = "bad_content_range"
    with pytest.raises(ga.ReaderRejection):
        _run(world, world["make_plan"]())
    assert all(r.read_calls == 0 for r in world["hub"].responses if r.status == 206)


def test_unexpected_redirect_destination_stops(world):
    world["hub"].mode["redirect"] = "evil"
    with pytest.raises(ga.NetworkAnomaly, match="redirect destination"):
        _run(world, world["make_plan"]())
    assert not any(host == "evil.example.com" for _, host, _ in world["hub"].log)


def test_oversized_footer_is_not_requested(world):
    plan = world["make_plan"]()
    plan["limits"]["footer_review_bytes"] = 64
    with pytest.raises(ga.MetadataAnomaly, match="review threshold"):
        _run(world, plan)
    ranges = [rng for _, host, rng in world["hub"].log if rng]
    assert all(int(r.split("-")[1]) - int(r.split("=")[1].split("-")[0]) + 1 <= 8 for r in ranges)


def test_missing_shard_stops(world):
    world["hub"].omit_from_paths_info.add(ga.shard_path(2))
    with pytest.raises(ga.MetadataAnomaly, match="absent from paths-info"):
        _run(world, world["make_plan"]())


def test_metadata_anomaly_stops_and_is_not_resumed_automatically(world, tmp_path):
    bad = write_shard(tmp_path / "bad.parquet", [(T0 + 2 * D, T0 + 2 * D + H, 1, 1)])  # round decrease
    world["hub"].files[ga.shard_path(1)] = bad
    plan = world["make_plan"]()
    with pytest.raises(ga.MetadataAnomaly, match="round_decrease"):
        _run(world, plan)
    with pytest.raises(ga.GateAStop, match="review required"):
        _run(world, plan)
    with pytest.raises(ga.MetadataAnomaly):  # explicit acknowledgment reuses records: no new request
        before = len(world["hub"].log)
        _run(world, plan, acknowledge_previous_stop=True)
    assert len(world["hub"].log) == before


def test_interrupted_run_resumes_without_refetching_and_charges_incomplete_exchange(world):
    plan = world["make_plan"]()
    world["hub"].fail_on.add(ga.shard_path(3))
    with pytest.raises(ConnectionResetError):
        _run(world, plan)
    assert not (world["run_dir"] / "run_status.json").exists()
    world["hub"].fail_on.clear()
    world["hub"].log.clear()
    status = _run(world, plan)
    assert status["shards_inspected"] == [1, 2, 3, 4]
    assert not any(rng and "POST" == m for m, _, rng in world["hub"].log)
    assert sum(1 for m, _, _ in world["hub"].log if m == "POST") == 0  # paths-info reused
    assert status["counters"]["incomplete_exchanges"] == 1
    assert status["counters"]["application_requests"] == 1 + 2 * 4 + 1  # interrupted request still counted


def test_duplicate_process_lock(world):
    plan = world["make_plan"]()
    paths = ga.RunPaths(world["run_dir"])
    paths.lock.write_text(json.dumps({"pid": os.getppid()}))
    with pytest.raises(ga.GateAStop, match="holds the run lock"):
        _run(world, plan)


def test_locked_plan_identity_and_checksums(world, tmp_path):
    plan = world["make_plan"]()
    path = tmp_path / "plan.json"
    data = ga.canonical_json(plan)
    path.write_bytes(data)
    assert ga.load_locked_plan(path, ga.sha256_bytes(data), world["root"]) == plan
    with pytest.raises(ga.PlanError, match="SHA-256"):
        ga.load_locked_plan(path, "0" * 64, world["root"])
    (world["root"] / "src" / "round_discovery.py").write_text("# changed\n")
    with pytest.raises(ga.PlanError, match="code changed"):
        ga.load_locked_plan(path, ga.sha256_bytes(data), world["root"])


def test_anchor_manifest_tampering_is_detected(world):
    (world["root"] / "outputs" / "anchor.json").write_text("{}")
    with pytest.raises(ga.PlanError, match="hash"):
        world["make_plan"]()


def test_run_directory_identity_mismatch(world):
    plan = world["make_plan"](shards=range(1, 3))
    _run(world, plan)
    other = world["make_plan"](shards=range(1, 4))
    with pytest.raises(ga.GateAStop, match="different plan"):
        _run(world, other)


def test_plan_rejects_budget_that_cannot_cover_all_shards(world):
    with pytest.raises(ga.PlanError, match="application requests"):
        world["make_plan"](limits={"max_application_requests": 5})


def test_counters_rebuild_from_journal():
    events = [
        {"event": "request_started", "exchange_id": "a", "requested_length": 8},
        {"event": "response_headers", "exchange_id": "a", "declared_length": 8},
        {"event": "exchange_completed", "exchange_id": "a", "body_bytes_read": 8},
        {"event": "request_started", "exchange_id": "b", "requested_length": 100},
        {"event": "redirect_hop", "exchange_id": "b"},
    ]
    c = ga.Counters.from_journal(events)
    assert (c.application_requests, c.redirect_hops, c.body_bytes, c.incomplete_exchanges) == (2, 1, 108, 1)
