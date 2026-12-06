"""Step 8 descriptive mechanism diagnostics (definitions fixed in research_notes.md, commit 7bca671).

Two layers:

* pure reference functions on small dense data (used by the synthetic tests and for
  aggregate-series calculations), and
* sparse DuckDB implementations over an account-minute table that never densify the
  account x minute matrix.  The table must have columns (user_id, m, x) with x > 0 only;
  zero-demand minutes are implicit.

Conventions: population moments divide by n (minutes) or D (days); the variance identity
net covariance = Var(S) - sum_a Var(X_a); synchrony index rho_bar = net covariance /
((sum sigma_a)^2 - sum sigma_a^2), the sigma_a sigma_b-weighted mean pairwise correlation.
A variance decomposition is not a decomposition of p99.
"""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

import numpy as np

MINUTES_PER_DAY = 1440
MINUTES_PER_HOUR = 60
BURST_MULTIPLIERS = (2.0, 3.0, 5.0)
ELIGIBILITY = (0.005, 0.01, 0.05)
PRIMARY_K, PRIMARY_F = 3.0, 0.01
MEDIAN_K, RESIDUAL_K = 3.0, 3.0
SEED_UNIFORM, SEED_WEIGHTED, SEED_NONPEAK = 8802, 8803, 8804
PROFILE_SAMPLE = 400
NONPEAK_SAMPLE = 1000


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


def pvar(values: Sequence[float]) -> float:
    a = np.asarray(values, dtype=float)
    return float(np.mean(a * a) - np.mean(a) ** 2)


def synchrony(total_variance: float, account_variances: Sequence[float]) -> dict[str, Any]:
    v = np.clip(np.asarray(account_variances, dtype=float), 0.0, None)
    sd = np.sqrt(v)
    net = float(total_variance - v.sum())
    denominator = float(sd.sum() ** 2 - v.sum())
    return {"aggregate_variance": float(total_variance), "sum_account_variances": float(v.sum()), "net_covariance": net,
            "net_covariance_share": net / total_variance if total_variance else None,
            "synchrony_index": net / denominator if denominator > 0 else None, "accounts": int(len(v))}


def loo_hour_baseline(series: Sequence[float], days: int) -> np.ndarray:
    """Per-minute leave-one-day-out mean for the same hour of day (dense reference)."""
    x = np.asarray(series, dtype=float).reshape(days, 24, MINUTES_PER_HOUR)
    cell = x.sum(axis=2)                       # (D, 24)
    hour = cell.sum(axis=0)                    # (24,)
    base = (hour[None, :] - cell) / ((days - 1) * MINUTES_PER_HOUR)
    return np.repeat(base[:, :, None], MINUTES_PER_HOUR, axis=2).reshape(-1)


def sub_hour_residual(series: Sequence[float], days: int) -> np.ndarray:
    x = np.asarray(series, dtype=float).reshape(days, 24, MINUTES_PER_HOUR)
    return (x - x.mean(axis=2, keepdims=True)).reshape(-1)


def daily_totals(series: Sequence[float], days: int) -> np.ndarray:
    return np.asarray(series, dtype=float).reshape(days, MINUTES_PER_DAY).sum(axis=1)


def dense_identities(accounts: Mapping[str, Sequence[float]], days: int) -> dict[str, dict[str, Any]]:
    """Brute-force reference for the four synchronization decompositions."""
    mats = {a: np.asarray(v, dtype=float) for a, v in accounts.items()}
    total = sum(mats.values())
    out = {}
    for name, f in (("raw", lambda s: s), ("tod_adjusted", lambda s: s - loo_hour_baseline(s, days)),
                    ("sub_hourly", lambda s: sub_hour_residual(s, days)), ("daily", lambda s: daily_totals(s, days))):
        out[name] = synchrony(pvar(f(total)), [pvar(f(v)) for v in mats.values()])
    return out


def aggregate_side(series: Sequence[float], days: int) -> dict[str, float]:
    s = np.asarray(series, dtype=float)
    return {"raw": pvar(s), "tod_adjusted": pvar(s - loo_hour_baseline(s, days)), "sub_hourly": pvar(sub_hour_residual(s, days)),
            "daily": pvar(daily_totals(s, days))}


def busiest(values: Sequence[float]) -> list[int]:
    n = len(values)
    k = -(-n // 100)
    return sorted(range(n), key=lambda i: (-values[i], i))[:k]


def middle_band(values: Sequence[float]) -> list[int]:
    """Minutes whose ascending order-statistic rank lies in [ceil(0.4 n), ceil(0.6 n)] (1-based; ties by earlier minute)."""
    n = len(values)
    order = sorted(range(n), key=lambda i: (values[i], i))
    lo, hi = -(-40 * n // 100), -(-60 * n // 100)
    return sorted(order[lo - 1:hi])


def weighted_quantile(values: Sequence[float], weights: Sequence[float], q: float) -> float | None:
    """Smallest value whose cumulative weight reaches q * total weight."""
    pairs = sorted((float(v), float(w)) for v, w in zip(values, weights) if w > 0 and v is not None and not math.isnan(v))
    if not pairs:
        return None
    total = sum(w for _, w in pairs)
    acc = 0.0
    for v, w in pairs:
        acc += w
        if acc >= q * total - 1e-12 * total:
            return v
    return pairs[-1][0]


def summarize(values: Sequence[float], weights: Sequence[float]) -> dict[str, Any]:
    """Account-weighted p10/p50/p90 and demand-weighted mean/median of a per-account statistic."""
    v = np.asarray(values, dtype=float)
    w = np.asarray(weights, dtype=float)
    keep = ~np.isnan(v)
    v, w = v[keep], w[keep]
    if not len(v):
        return {"n": 0}
    ones = np.ones_like(v)
    return {"n": int(len(v)), "account_p10": weighted_quantile(v, ones, 0.1), "account_p50": weighted_quantile(v, ones, 0.5),
            "account_p90": weighted_quantile(v, ones, 0.9), "demand_weighted_mean": float(np.sum(v * w) / np.sum(w)),
            "demand_weighted_p50": weighted_quantile(v, w, 0.5)}


def distribution(values: Sequence[float]) -> dict[str, Any]:
    v = np.asarray([x for x in values if x is not None and not math.isnan(x)], dtype=float)
    if not len(v):
        return {"n": 0}
    s = np.sort(v)
    q = lambda p: float(s[max(1, -(-int(round(p * 1000)) * len(s) // 1000)) - 1])  # x_(ceil(p n))
    return {"n": int(len(s)), "p10": q(0.1), "p50": q(0.5), "p90": q(0.9), "mean": float(s.mean()), "min": float(s[0]), "max": float(s[-1])}


def pearson(a: Sequence[float], b: Sequence[float]) -> float | None:
    x, y = np.asarray(a, float), np.asarray(b, float)
    x, y = x - x.mean(), y - y.mean()
    d = math.sqrt(float((x * x).sum() * (y * y).sum()))
    return float((x * y).sum() / d) if d > 0 else None


def circular_resultant(hours: Sequence[int], weights: Sequence[float] | None = None) -> float:
    h = np.asarray(hours, float)
    w = np.ones_like(h) if weights is None else np.asarray(weights, float)
    ang = 2 * math.pi * h / 24
    return float(math.hypot(float((w * np.cos(ang)).sum()), float((w * np.sin(ang)).sum())) / w.sum())


def entropy_bits(hours: Sequence[int], weights: Sequence[float] | None = None) -> float:
    w = np.ones(len(hours)) if weights is None else np.asarray(weights, float)
    hist = np.bincount(np.asarray(hours, int), weights=w, minlength=24)
    p = hist[hist > 0] / hist.sum()
    return float(-(p * np.log2(p)).sum())


def uniform_sample(ids: Sequence[str], k: int, seed: int) -> list[str]:
    ordered = sorted(ids)
    if len(ordered) <= k:
        return ordered
    rng = np.random.default_rng(seed)
    return sorted(ordered[i] for i in rng.choice(len(ordered), size=k, replace=False))


def weighted_sample(ids: Sequence[str], weights: Mapping[str, float], k: int, seed: int) -> list[str]:
    """Efraimidis-Spirakis weighted sampling without replacement (keys u^(1/w)); ids sorted first."""
    ordered = sorted(i for i in ids if weights[i] > 0)
    if len(ordered) <= k:
        return ordered
    rng = np.random.default_rng(seed)
    u = rng.random(len(ordered))
    keys = np.log(u) / np.asarray([weights[i] for i in ordered], float)  # log(u^(1/w)), monotone
    top = np.argsort(-keys, kind="stable")[:k]
    return sorted(ordered[i] for i in top)


def mean_pairwise_correlation(profiles: Sequence[Sequence[float]]) -> float | None:
    m = np.asarray(profiles, float)
    if len(m) < 2:
        return None
    c = m - m.mean(axis=1, keepdims=True)
    norm = np.sqrt((c * c).sum(axis=1))
    c = c[norm > 0] / norm[norm > 0, None]
    if len(c) < 2:
        return None
    corr = c @ c.T
    iu = np.triu_indices(len(c), 1)
    return float(corr[iu].mean())


def dispersion_index(counts: Sequence[float], probabilities: Sequence[float]) -> float | None:
    p = np.asarray(probabilities, float)
    expected = float((p * (1 - p)).sum())
    return pvar(counts) / expected if expected > 0 else None


def runs(minutes: Sequence[int]) -> list[int]:
    """Lengths of maximal runs of consecutive integers in a sorted minute list."""
    out, length, prev = [], 0, None
    for m in minutes:
        if prev is not None and m == prev + 1:
            length += 1
        else:
            if length:
                out.append(length)
            length = 1
        prev = m
    if length:
        out.append(length)
    return out


def autocorrelation(series: Sequence[float], lag: int) -> float | None:
    x = np.asarray(series, float)
    n = len(x)
    mu, var = x.mean(), pvar(x)
    if var <= 0 or lag >= n:
        return None
    return float((np.dot(x[:-lag], x[lag:]) / (n - lag) - mu * mu) / var)


# ---------------------------------------------------------------------------
# Sparse DuckDB implementation (table px: user_id, m, x > 0)
# ---------------------------------------------------------------------------


def prepare(con, source_sql: str, n: int, days: int) -> None:
    """Create temp table px from a SELECT returning (user_id, m, x); keeps x > 0; adds d, h."""
    con.execute("DROP TABLE IF EXISTS px")
    con.execute(f"CREATE TEMP TABLE px AS SELECT user_id, CAST(m AS INTEGER) AS m, CAST(m // {MINUTES_PER_DAY} AS INTEGER) AS d, "
                f"CAST((m % {MINUTES_PER_DAY}) // {MINUTES_PER_HOUR} AS INTEGER) AS h, CAST(x AS DOUBLE) AS x "
                f"FROM ({source_sql}) WHERE x > 0 AND m >= 0 AND m < {n}")
    con.execute("DROP TABLE IF EXISTS cells")
    con.execute("CREATE TEMP TABLE cells AS SELECT user_id, d, h, sum(x) AS c FROM px GROUP BY 1, 2, 3")
    con.execute("DROP TABLE IF EXISTS hours")
    con.execute("CREATE TEMP TABLE hours AS SELECT user_id, h, sum(c) AS hh, count(*) AS nd FROM cells GROUP BY 1, 2")
    denom = (days - 1) * MINUTES_PER_HOUR
    con.execute("DROP TABLE IF EXISTS acct")
    con.execute(f"""CREATE TEMP TABLE acct AS
        WITH base AS (SELECT user_id, count(*) AS cnt, sum(x) AS sx, sum(x*x) AS sxx, max(x) AS mx,
                             quantile_disc(x, 0.5) AS med FROM px GROUP BY 1),
             act AS (SELECT c.user_id, sum(-2 * ((h.hh - c.c) / {denom}) * c.c + {MINUTES_PER_HOUR} * power((h.hh - c.c) / {denom}, 2)) AS t_active,
                            sum(c.c * c.c) / {MINUTES_PER_HOUR} AS sub_cells
                     FROM cells c JOIN hours h USING (user_id, h) GROUP BY 1),
             ina AS (SELECT user_id, sum(({days} - nd) * {MINUTES_PER_HOUR} * power(hh / {denom}, 2)) AS t_inactive FROM hours GROUP BY 1),
             day AS (SELECT user_id, sum(y * y) AS syy FROM (SELECT user_id, d, sum(x) AS y FROM px GROUP BY 1, 2) GROUP BY 1)
        SELECT b.*, b.sx / {n} AS mu,
               greatest(b.sxx / {n} - power(b.sx / {n}, 2), 0) AS var_raw,
               greatest((b.sxx + a.t_active + i.t_inactive) / {n}, 0) AS var_tod,
               greatest((b.sxx - a.sub_cells) / {n}, 0) AS var_sub,
               greatest(dy.syy / {days} - power(b.sx / {days}, 2), 0) AS var_daily,
               b.cnt / {n}::DOUBLE AS active_fraction
        FROM base b JOIN act a USING (user_id) JOIN ina i USING (user_id) JOIN day dy USING (user_id)""")


def minute_aggregates(con, n: int) -> dict[str, np.ndarray]:
    rows = con.execute("SELECT m, sum(x), sum(x*x), count(*), max(x) FROM px GROUP BY 1").fetchall()
    out = {k: np.zeros(n) for k in ("s", "ss", "cnt", "mx")}
    for m, s, ss, c, mx in rows:
        out["s"][m], out["ss"][m], out["cnt"][m], out["mx"][m] = s, ss, c, mx
    return out


def identities(con, aggregate: Sequence[float], days: int) -> dict[str, Any]:
    side = aggregate_side(aggregate, days)
    cols = {"raw": "var_raw", "tod_adjusted": "var_tod", "sub_hourly": "var_sub", "daily": "var_daily"}
    out = {}
    for name, col in cols.items():
        v = [r[0] for r in con.execute(f"SELECT {col} FROM acct").fetchall()]
        out[name] = synchrony(side[name], v)
    return out


def _burst_conditions(n: int, days: int) -> dict[str, str]:
    denom = (days - 1) * MINUTES_PER_HOUR
    cond = {}
    for f in ELIGIBILITY:
        e = f"a.active_fraction >= {f}"
        tag = f"f{f * 100:g}".replace(".", "p")
        for k in BURST_MULTIPLIERS:
            cond[f"mean{k:g}x_{tag}"] = f"({e} AND p.x > {k} * a.mu)"
        cond[f"median{MEDIAN_K:g}x_{tag}"] = f"({e} AND p.x > {MEDIAN_K} * a.med)"
        cond[f"residual{RESIDUAL_K:g}sd_{tag}"] = f"({e} AND p.x - (hr.hh - c.c) / {denom} > {RESIDUAL_K} * sqrt(a.var_tod))"
    return cond


def burst_tables(con, n: int, days: int) -> tuple[dict[str, dict[str, np.ndarray]], dict[str, list[float]], dict[str, Any]]:
    """Per-minute burst counts / demand / mu-weighted shares and per-account burst probabilities, for every criterion."""
    cond = _burst_conditions(n, days)
    joins = "FROM px p JOIN acct a USING (user_id) JOIN cells c USING (user_id, d, h) JOIN hours hr USING (user_id, h)"
    select = ", ".join(f"sum(CASE WHEN {c} THEN 1 ELSE 0 END) AS \"{k}_n\", sum(CASE WHEN {c} THEN p.x ELSE 0 END) AS \"{k}_x\", "
                       f"sum(CASE WHEN {c} THEN a.mu ELSE 0 END) AS \"{k}_mu\"" for k, c in cond.items())
    rows = con.execute(f"SELECT p.m, {select} {joins} GROUP BY 1").fetchall()
    per_minute = {k: {s: np.zeros(n) for s in ("n", "x", "mu")} for k in cond}
    for row in rows:
        m = row[0]
        for i, k in enumerate(cond):
            per_minute[k]["n"][m], per_minute[k]["x"][m], per_minute[k]["mu"][m] = row[1 + 3 * i], row[2 + 3 * i], row[3 + 3 * i]
    select_a = ", ".join(f"sum(CASE WHEN {c} THEN 1 ELSE 0 END) AS \"{k}\"" for k, c in cond.items())
    prob: dict[str, list[float]] = {k: [] for k in cond}
    for row in con.execute(f"SELECT p.user_id, {select_a} {joins} GROUP BY 1").fetchall():
        for i, k in enumerate(cond):
            prob[k].append(row[1 + i] / n)
    eligible = {}
    for f in ELIGIBILITY:
        tag = f"f{f * 100:g}".replace(".", "p")
        cnt, mu_sum, share = con.execute(f"SELECT count(*), sum(mu), sum(sx) / (SELECT sum(sx) FROM acct) FROM acct WHERE active_fraction >= {f}").fetchone()
        eligible[tag] = {"accounts": cnt, "sum_mu": mu_sum, "demand_share": share}
    return per_minute, prob, eligible


def account_burstiness(con, n: int) -> dict[str, Any]:
    """Per-account statistics for eligible (primary f) accounts; returns arrays keyed by user_id order."""
    f = PRIMARY_F
    base = con.execute(f"SELECT user_id, sx, mu, sqrt(var_raw), mx, active_fraction, cnt, sxx FROM acct WHERE active_fraction >= {f} ORDER BY user_id").fetchall()
    epis = dict((u, (e, dur)) for u, e, dur in con.execute(f"""
        WITH fl AS (SELECT p.user_id, p.m, p.m - row_number() OVER (PARTITION BY p.user_id ORDER BY p.m) AS g
                    FROM px p JOIN acct a USING (user_id) WHERE a.active_fraction >= {f} AND p.x > {PRIMARY_K} * a.mu)
        SELECT user_id, count(DISTINCT g), count(*) / count(DISTINCT g) FROM fl GROUP BY 1""").fetchall())
    lags = {}
    for lag in (1, 60):
        lags[lag] = dict(con.execute(f"""
            SELECT p.user_id, sum(p.x * q.x) FROM px p JOIN acct a USING (user_id) JOIN px q ON q.user_id = p.user_id AND q.m = p.m + {lag}
            WHERE a.active_fraction >= {f} GROUP BY 1""").fetchall())
    stats = {k: [] for k in ("cv", "active_fraction", "peak_to_average", "conditional_cv", "episodes_per_day", "episode_minutes", "acf1", "acf60")}
    weights, users = [], []
    days = n / MINUTES_PER_DAY
    for u, sx, mu, sd, mx, af, cnt, sxx in base:
        users.append(u)
        weights.append(sx)
        stats["cv"].append(sd / mu if mu > 0 else math.nan)
        stats["active_fraction"].append(af)
        stats["peak_to_average"].append(mx / mu if mu > 0 else math.nan)
        cm = sx / cnt
        stats["conditional_cv"].append(math.sqrt(max(sxx / cnt - cm * cm, 0)) / cm if cm > 0 else math.nan)
        e, dur = epis.get(u, (0, math.nan))
        stats["episodes_per_day"].append(e / days)
        stats["episode_minutes"].append(dur if e else math.nan)
        var = sd * sd
        for lag, key in ((1, "acf1"), (60, "acf60")):
            cross = lags[lag].get(u, 0.0) or 0.0
            stats[key].append((cross / (n - lag) - mu * mu) / var if var > 0 else math.nan)
    return {"users": users, "weights": weights, "stats": stats}


def hourly_profiles(con, eligible_f: float = PRIMARY_F) -> tuple[list[str], np.ndarray, np.ndarray]:
    rows = con.execute(f"SELECT h.user_id, h.h, h.hh FROM hours h JOIN acct a USING (user_id) WHERE a.active_fraction >= {eligible_f}").fetchall()
    users = sorted({r[0] for r in rows})
    index = {u: i for i, u in enumerate(users)}
    mat = np.zeros((len(users), 24))
    for u, h, v in rows:
        mat[index[u], h] = v
    total = np.zeros(24)
    for h, v in con.execute("SELECT h, sum(hh) FROM hours GROUP BY 1").fetchall():
        total[h] = v
    return users, mat, total


def peak_minute_composition(con, minutes: Sequence[int], top10: Sequence[str], burst_sql: str) -> list[dict[str, Any]]:
    """Per selected minute: active, top1/top5/top10 share, effective, share outside period top ten, burst count/share."""
    if not minutes:
        return []
    mlist = ",".join(str(int(m)) for m in minutes)
    tlist = ",".join("'" + u.replace("'", "''") + "'" for u in top10) or "''"
    rows = con.execute(f"""
        WITH sel AS (SELECT p.user_id, p.m, p.x, a.mu, a.active_fraction,
                            row_number() OVER (PARTITION BY p.m ORDER BY p.x DESC, p.user_id) AS r
                     FROM px p JOIN acct a USING (user_id) WHERE p.m IN ({mlist}))
        SELECT m, count(*), sum(x), sum(x*x), max(x),
               sum(CASE WHEN r <= 5 THEN x ELSE 0 END), sum(CASE WHEN r <= 10 THEN x ELSE 0 END),
               sum(CASE WHEN user_id NOT IN ({tlist}) THEN x ELSE 0 END),
               sum(CASE WHEN {burst_sql} THEN 1 ELSE 0 END), sum(CASE WHEN {burst_sql} THEN x ELSE 0 END)
        FROM sel GROUP BY 1 ORDER BY 1""").fetchall()
    out = []
    for m, cnt, s, ss, mx, t5, t10, outside, bn, bx in rows:
        out.append({"m": m, "active": cnt, "total": s, "top1": mx / s, "top5": t5 / s, "top10": t10 / s, "effective": s * s / ss,
                    "outside_top10": outside / s, "burst_accounts": bn, "burst_share": bx / s})
    return out
