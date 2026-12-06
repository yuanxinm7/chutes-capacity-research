"""Synthetic tests for the Step 8 mechanism diagnostics: sparse SQL paths equal dense brute force."""

from __future__ import annotations

import math

import duckdb
import numpy as np
import pytest

from src import mechanism_diagnostics as md

DAYS = 3
N = DAYS * md.MINUTES_PER_DAY


def _accounts(seed: int = 7) -> dict[str, np.ndarray]:
    rng = np.random.default_rng(seed)
    out = {}
    for i, density in enumerate((0.5, 0.2, 0.05, 0.012, 0.004)):
        active = rng.random(N) < density
        values = np.where(active, rng.integers(1, 1000, N), 0).astype(float)
        if i == 0:  # a daily rhythm and growth for one account
            hour = (np.arange(N) % md.MINUTES_PER_DAY) // 60
            values = values * (1 + (hour >= 12)) * (1 + np.arange(N) // md.MINUTES_PER_DAY)
        out[f"u{i}"] = values
    out["u5"] = np.zeros(N)
    out["u5"][[10, 11, 12, 2000]] = [500, 600, 700, 50]  # tiny account (ineligible at 1 %)
    return out


def _con(accounts):
    con = duckdb.connect()
    rows = [(a, m, float(v)) for a, s in accounts.items() for m, v in enumerate(s) if v > 0]
    con.execute("CREATE TABLE src (user_id VARCHAR, m BIGINT, x DOUBLE)")
    con.executemany("INSERT INTO src VALUES (?, ?, ?)", rows)
    md.prepare(con, "SELECT user_id, m, x FROM src", N, DAYS)
    return con


def test_synchrony_identity_hand_checked() -> None:
    # two perfectly correlated accounts: rho_bar = 1; anti-correlated: -1; independent-like: 0
    a, b = [1.0, 0.0, 1.0, 0.0], [2.0, 0.0, 2.0, 0.0]
    s = md.synchrony(md.pvar(np.add(a, b)), [md.pvar(a), md.pvar(b)])
    assert s["synchrony_index"] == pytest.approx(1.0) and s["net_covariance"] == pytest.approx(2 * math.sqrt(0.25 * 1.0))
    c = [0.0, 1.0, 0.0, 1.0]
    assert md.synchrony(md.pvar(np.add(a, c)), [md.pvar(a), md.pvar(c)])["synchrony_index"] == pytest.approx(-1.0)
    single = md.synchrony(1.0, [1.0])
    assert single["synchrony_index"] is None and single["net_covariance"] == 0.0


def test_sparse_identities_equal_dense_reference() -> None:
    accounts = _accounts()
    con = _con(accounts)
    total = sum(accounts.values())
    agg = md.minute_aggregates(con, N)
    assert np.allclose(agg["s"], total)
    sparse = md.identities(con, agg["s"], DAYS)
    dense = md.dense_identities(accounts, DAYS)
    for name in ("raw", "tod_adjusted", "sub_hourly", "daily"):
        for key in ("aggregate_variance", "sum_account_variances", "net_covariance", "synchrony_index"):
            assert sparse[name][key] == pytest.approx(dense[name][key], rel=1e-9, abs=1e-6), (name, key)
    # each account's tod residual sums to zero
    for v in accounts.values():
        assert (v - md.loo_hour_baseline(v, DAYS)).sum() == pytest.approx(0.0, abs=1e-6)


def test_burst_counts_probabilities_and_shares_match_dense() -> None:
    accounts = _accounts()
    con = _con(accounts)
    per_minute, prob, eligible = md.burst_tables(con, N, DAYS)
    mu = {a: v.mean() for a, v in accounts.items()}
    af = {a: (v > 0).mean() for a, v in accounts.items()}
    elig = [a for a in accounts if af[a] >= 0.01]
    assert eligible["f1"]["accounts"] == len(elig)
    flags = {a: accounts[a] > 3 * mu[a] for a in elig}
    count = sum(flags[a].astype(float) for a in elig)
    assert np.array_equal(per_minute["mean3x_f1"]["n"], count)
    assert np.allclose(per_minute["mean3x_f1"]["x"], sum(np.where(flags[a], accounts[a], 0) for a in elig))
    assert np.allclose(per_minute["mean3x_f1"]["mu"], sum(np.where(flags[a], mu[a], 0) for a in elig))
    assert sorted(prob["mean3x_f1"]) == pytest.approx(sorted([flags[a].mean() for a in elig] + [0.0] * (len(prob["mean3x_f1"]) - len(elig))))
    # residual bursts against the dense leave-one-day-out baseline
    res = {a: accounts[a] - md.loo_hour_baseline(accounts[a], DAYS) for a in elig}
    rcount = sum(((accounts[a] > 0) & (res[a] > 3 * res[a].std())).astype(float) for a in elig)
    assert np.array_equal(per_minute["residual3sd_f1"]["n"], rcount)
    # median criterion
    med = {a: float(np.sort(accounts[a][accounts[a] > 0])[math.ceil(0.5 * (accounts[a] > 0).sum()) - 1]) for a in elig}
    mcount = sum((accounts[a] > 3 * med[a]).astype(float) for a in elig)
    assert np.array_equal(per_minute["median3x_f1"]["n"], mcount)
    # dispersion index: independent benchmark ~1 for a constant count is 0
    assert md.dispersion_index([2, 2, 2], [0.5, 0.5]) == 0.0


def test_account_burstiness_matches_dense() -> None:
    accounts = _accounts()
    con = _con(accounts)
    b = md.account_burstiness(con, N)
    for i, u in enumerate(b["users"]):
        v = accounts[u]
        mu, sd = v.mean(), v.std()
        assert b["stats"]["cv"][i] == pytest.approx(sd / mu)
        assert b["stats"]["peak_to_average"][i] == pytest.approx(v.max() / mu)
        active = v[v > 0]
        assert b["stats"]["conditional_cv"][i] == pytest.approx(active.std() / active.mean())
        assert b["stats"]["acf1"][i] == pytest.approx(md.autocorrelation(v, 1))
        assert b["stats"]["acf60"][i] == pytest.approx(md.autocorrelation(v, 60))
        r = md.runs(list(np.flatnonzero(v > 3 * mu)))
        assert b["stats"]["episodes_per_day"][i] == pytest.approx(len(r) / DAYS)
        if r:
            assert b["stats"]["episode_minutes"][i] == pytest.approx(sum(r) / len(r))
    assert "u5" not in b["users"]  # ineligible at 1 %


def test_peak_composition_and_profiles_match_dense() -> None:
    accounts = _accounts()
    con = _con(accounts)
    total = sum(accounts.values())
    peak = md.busiest(list(total))
    assert len(peak) == -(-N // 100)
    top10 = ["u0"]
    rows = md.peak_minute_composition(con, peak, top10, "(active_fraction >= 0.01 AND x > 3 * mu)")
    mu = {a: v.mean() for a, v in accounts.items()}
    for r in rows:
        vals = np.array([accounts[a][r["m"]] for a in accounts])
        s = vals.sum()
        ranked = np.sort(vals)[::-1]
        assert r["active"] == (vals > 0).sum() and r["top1"] == pytest.approx(ranked[0] / s)
        assert r["top5"] == pytest.approx(ranked[:5].sum() / s) and r["effective"] == pytest.approx(s * s / (vals ** 2).sum())
        assert r["outside_top10"] == pytest.approx((s - accounts["u0"][r["m"]]) / s)
        bursting = [a for a in accounts if (accounts[a] > 0).mean() >= 0.01 and accounts[a][r["m"]] > 3 * mu[a]]
        assert r["burst_accounts"] == len(bursting)
    users, mat, agg = md.hourly_profiles(con)
    hour = (np.arange(N) % md.MINUTES_PER_DAY) // 60
    for i, u in enumerate(users):
        assert np.allclose(mat[i], np.bincount(hour, weights=accounts[u], minlength=24))
    assert np.allclose(agg, np.bincount(hour, weights=total, minlength=24))


def test_pure_helpers_hand_checked() -> None:
    assert md.weighted_quantile([1, 2, 3], [1, 1, 1], 0.5) == 2 and md.weighted_quantile([1, 2, 3], [1, 1, 10], 0.5) == 3
    s = md.summarize([1.0, 2.0, float("nan"), 10.0], [1.0, 1.0, 5.0, 8.0])
    assert s["n"] == 3 and s["account_p50"] == 2.0 and s["demand_weighted_mean"] == pytest.approx((1 + 2 + 80) / 10)
    assert md.circular_resultant([0, 12]) == pytest.approx(0.0, abs=1e-12) and md.circular_resultant([5, 5, 5]) == pytest.approx(1.0)
    assert md.entropy_bits([0, 1, 2, 3]) == pytest.approx(2.0) and md.entropy_bits([7, 7]) == 0.0
    assert md.runs([1, 2, 3, 7, 9, 10]) == [3, 1, 2] and md.runs([]) == []
    assert md.middle_band(list(range(10))) == [3, 4, 5]
    assert md.busiest([5, 9, 9, 1] + [0] * 196) == [1, 2]
    assert md.mean_pairwise_correlation([[1, 2, 3], [2, 4, 6], [3, 2, 1]]) == pytest.approx((1 - 1 - 1) / 3)
    ids = [f"a{i}" for i in range(50)]
    assert md.uniform_sample(ids, 10, 1) == md.uniform_sample(list(reversed(ids)), 10, 1) and len(md.uniform_sample(ids, 10, 1)) == 10
    w = {i: (100.0 if i == "a3" else 1.0) for i in ids}
    picks = md.weighted_sample(ids, w, 5, 2)
    assert "a3" in picks and picks == md.weighted_sample(ids, w, 5, 2) and md.uniform_sample(ids[:3], 10, 1) == sorted(ids[:3])
    assert md.distribution([1, 2, 3, 4])["p50"] == 2.0 and md.pearson([1, 1], [1, 2]) is None


def test_whole_day_rotation_preserves_account_variances_so_aggregate_change_is_net_covariance() -> None:
    accounts = _accounts()
    real = md.dense_identities(accounts, DAYS)
    rng = np.random.default_rng(3)
    rotated = {a: np.roll(v.reshape(DAYS, -1), int(rng.integers(DAYS)), axis=0).reshape(-1) for a, v in accounts.items()}
    rot = md.dense_identities(rotated, DAYS)
    for name in ("raw", "tod_adjusted", "sub_hourly", "daily"):
        assert rot[name]["sum_account_variances"] == pytest.approx(real[name]["sum_account_variances"], rel=1e-12), name
        delta_var = real[name]["aggregate_variance"] - rot[name]["aggregate_variance"]
        delta_cov = real[name]["net_covariance"] - rot[name]["net_covariance"]
        assert delta_var == pytest.approx(delta_cov, rel=1e-9, abs=1e-6), name
    side = md.aggregate_side(sum(accounts.values()), DAYS)
    for name in ("raw", "tod_adjusted", "sub_hourly", "daily"):
        assert side[name] == pytest.approx(real[name]["aggregate_variance"], rel=1e-12)


def test_burst_indicator_synchrony_equals_weighted_pairwise_indicator_correlation() -> None:
    accounts = _accounts()
    con = _con(accounts)
    per_minute, prob, _ = md.burst_tables(con, N, DAYS)
    mu = {a: v.mean() for a, v in accounts.items()}
    elig = [a for a in accounts if (accounts[a] > 0).mean() >= 0.01]
    ind = [(accounts[a] > 3 * mu[a]).astype(float) for a in elig]
    sync = md.synchrony(md.pvar(per_minute["mean3x_f1"]["n"]), [p * (1 - p) for p in prob["mean3x_f1"]])["synchrony_index"]
    sd = [v.std() for v in ind]
    num = sum(np.mean((ind[i] - ind[i].mean()) * (ind[j] - ind[j].mean())) for i in range(len(ind)) for j in range(len(ind)) if i != j)
    den = sum(sd[i] * sd[j] for i in range(len(ind)) for j in range(len(ind)) if i != j)
    assert sync == pytest.approx(num / den, rel=1e-9)
