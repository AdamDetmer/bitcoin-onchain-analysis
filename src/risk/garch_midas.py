"""GARCH-MIDAS z nastrojami w składniku długookresowym (Engle, Ghysels i Sohn, 2013; Conrad, Custovic i Ghysels, 2018).

Zmienność zwrotu = krótki składnik GJR-GARCH(1,1) o średniej 1 x wolny składnik tau_t:
    log tau_t = m + theta_RV * suma phi_k(w1) RV_(t-k) + suma_j theta_j * suma phi_k(w2) X_j,(t-k),  k = 1..K
phi - malejące wagi Beta(1, w), K = 90 dni, X = tłum, wieloryby, instytucje, rozrzut. Szacowanie największą wiarygodnością
z rozkładem t. VaR i ES: prognoza zmienności x kwantyl standaryzowanych zwrotów z próby uczącej, jak w src.risk.var_es.

Po co: w innych klasach modeli (GAS, ES-CAViaR, lasy) nastroje nie pomagały. Tu nastroje zmieniają się wolno i działają
tam, gdzie teoria je umieszcza - w składniku długookresowym. Wersji z podziałem tłum / wieloryby / instytucje dla BTC
w literaturze nie znaleźliśmy.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: MIDAS (RV + nastroje) vs MIDAS (RV), łączna strata FZ0, po 11.01.2024, DM jednostronny, p < 0,05;
  - pomocniczo: ten sam ogon zależny od nastrojów co w H8, ale ze skalą z MIDAS (RV) - czy mechanizm H8 działa przy
    zupełnie innym modelu zmienności; oba modele vs HAR + rynek; pozostałe okresy;
  - K, postać wag i zestaw X bez zmian po obejrzeniu wyników.

Uruchomienie z katalogu głównego repo (CPU, ok. 1-2 min):
    python -m src.risk.garch_midas [--jobs 6]
Wynik: data/processed/risk/garch_midas.parquet, garch_midas.json
"""
from __future__ import annotations

import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from numba import njit
from scipy.optimize import minimize
from scipy.special import gammaln
from scipy.stats import norm

from src.risk.anatomy import PERIODS
from src.risk.long_eval import LEVELS, REF, VAR_ES
from src.risk.placebo import TAIL, _data, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
K = 90
RVM, LAYM, TAILM = "GARCH-MIDAS (RV)", "GARCH-MIDAS (RV + nastroje)", "GARCH-MIDAS (RV), ogon zależny od nastrojów"


@njit(cache=True)
def _short(e2, neg, a, g, b):
    """GJR o średniej bezwarunkowej 1; e2 = r^2 / tau. Zwraca g_t dla każdego dnia i jeden krok naprzód."""
    n = len(e2)
    h = np.empty(n + 1)
    h[0] = 1.0
    c = 1 - a - g / 2 - b
    for t in range(n):
        h[t + 1] = c + (a + g * neg[t]) * e2[t] + b * h[t]
    return h


def _weights(w):
    k = np.arange(1, K + 1)
    x = (1 - k / (K + 1)) ** (w - 1)
    return x / x.sum()


def _unpack(p, nx):
    s = lambda x: 1 / (1 + np.exp(-np.clip(x, -30, 30)))
    pers = 0.999 * s(p[0])                                       # a + g/2 + b
    share = s(p[1])
    asym = 2 * s(p[2]) - 1                                       # g = asym * a; wariancja dodatnia, bo a + g >= 0
    a = pers * share * 0.5 / (1 + asym / 2)
    g, b = asym * a, pers - pers * share * 0.5
    nu = 2.1 + 47.9 * s(p[3])
    return a, g, b, nu, p[4], p[5], 1 + np.exp(np.clip(p[6], -5, 4)), p[7:7 + nx], (1 + np.exp(np.clip(p[7 + nx], -5, 4)) if nx else None)


def log_tau(q, RVl, Xl):
    _, _, _, _, m, trv, w1, tx, w2 = q
    lt = m + trv * (RVl @ _weights(w1))
    if len(tx):
        lt = lt + (Xl @ _weights(w2)) @ tx                      # Xl: (n, j, K)
    return np.clip(lt, -4, 9)


def _nll(p, r, neg, RVl, Xl, nx):
    q = _unpack(p, nx)
    a, g, b, nu = q[:4]
    tau = np.exp(log_tau(q, RVl, Xl))
    v = tau * _short(r ** 2 / tau, neg, a, g, b)[:-1]
    ll = gammaln((nu + 1) / 2) - gammaln(nu / 2) - .5 * np.log(np.pi * (nu - 2)) - .5 * np.log(v) - (nu + 1) / 2 * np.log1p(r ** 2 / (v * (nu - 2)))
    f = -ll[30:].mean() + 1e-4 * float(np.sum(np.asarray(p) ** 2)) / len(p)          # śladowa kara: brak ucieczki parametrów
    return f if np.isfinite(f) else 1e6


def fit(r, neg, RVl, Xl, nx, warm):
    starts = ([warm] if warm is not None else []) + [np.r_[3.0, -1.5, 0.0, -2.0, 2.0, 0.3, 1.0, np.zeros(nx), np.full(1 if nx else 0, 1.0)]]
    best = None
    for s in starts:
        o = minimize(_nll, s, args=(r, neg, RVl, Xl, nx), method="L-BFGS-B", options={"maxiter": 150})
        if best is None or o.fun < best.fun:
            best = o
    return best.x


def lags(M: np.ndarray) -> np.ndarray:
    """(n, j) -> (n, j, K): opóźnienia 1..K; braki sprzed początku szeregu = 0 (średnia)."""
    n, j = M.shape
    P = np.vstack([np.zeros((K, j)), M])
    return np.stack([P[K - k: K - k + n] for k in range(1, K + 1)], axis=2)


def chunk(refits, ends, dates, r, RV, X, warmstart):
    from src.risk.var_es import _rows, _tail_quantiles
    out, warm, pars = [], {0: None, X.shape[1]: None}, []
    for R, Rn in zip(refits, ends):
        tr = dates < R
        seg = (dates >= R) & (dates < Rn)
        upto = dates < Rn
        mu, sd = np.nanmean(X[tr], 0), np.nanstd(X[tr], 0)
        Z = np.nan_to_num((X - mu) / sd)
        lr = np.log(RV)
        lr = np.where(np.isfinite(lr), lr, np.nan)
        lz = np.nan_to_num((lr - np.nanmean(lr[tr])) / np.nanstd(lr[tr]))
        RVl, Xl = lags(lz[:, None])[:, 0], lags(Z)
        m0 = r[tr].mean()
        e = r - m0
        neg = (e < 0).astype(float)
        for nx in (0, X.shape[1]):
            p = fit(e[tr], neg[tr], RVl[tr], Xl[tr], nx, warm[nx])
            warm[nx] = p
            q = _unpack(p, nx)
            tau = np.exp(log_tau(q, RVl, Xl))
            s = np.sqrt(tau * _short(e ** 2 / tau, neg, *q[:3])[:-1])          # s_t zależy tylko od dni < t
            z = r / s
            zt = z[tr][30:]
            V, E, ratio = {}, {}, {}
            for lv in LEVELS:
                c = np.quantile(zt, lv)
                V[lv], E[lv] = s[seg] * c, s[seg] * zt[zt <= c].mean()
                ratio[lv] = zt[zt <= c].mean() / c
            out.append(_rows(dates[seg], LAYM if nx else RVM, r[seg], s[seg], V, E))
            if nx:
                pars.append({"month": R, **dict(zip(["tlum", "wieloryby", "instytucje", "div_rozrzut"], q[7])), "w2": q[8], "theta_rv": q[5]})
            else:                                               # ogon H8: nastroje z dnia t-1
                F = np.vstack([np.zeros((1, X.shape[1])), Z[:-1]])
                keep = np.flatnonzero(tr)[30:]
                Q, Eq = _tail_quantiles(F[keep], z[keep], F[seg], ratio)
                out.append(_rows(dates[seg], TAILM, r[seg], s[seg], {lv: s[seg] * Q[lv] for lv in LEVELS}, {lv: s[seg] * Eq[lv] for lv in LEVELS}))
    return out, pars


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    from src.risk.garch_midas import chunk as job              # z modułu, nie z __main__ (procesy robocze loky)
    from src.risk.var_es import CORE
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    t0 = time.time()
    X, _, _, _, refits, ends = _data()
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index().loc[X.index.min():X.index.max()]
    r = (100 * p["log_return"])
    ok = r.notna()
    dates, r = p.index[ok], r[ok].to_numpy()
    RV, C = p.loc[ok, "rv"].to_numpy() * 100, X[CORE].reindex(dates).to_numpy()
    print(f"Dni: {len(dates)}, brak zwrotu: {int((~ok).sum())}", flush=True)
    ends = ends[:-1] + [X.index.max() + pd.Timedelta(days=1)]
    parts = np.array_split(np.arange(len(refits)), a.jobs * 2)
    res = Parallel(n_jobs=a.jobs)(delayed(job)([refits[i] for i in c], [ends[i] for i in c], dates, r, RV, C, True) for c in parts)
    D = pd.concat([f for o, _ in res for f in o], ignore_index=True)
    D.to_parquet(os.path.join(OUT, "garch_midas.parquet"), index=False)
    pars = pd.DataFrame([x for _, q in res for x in q])
    old = pd.read_parquet(VAR_ES)
    L = _losses(pd.concat([D, old[old["model"].isin([REF, TAIL, "GARCH-t"])]], ignore_index=True))
    L = {lv: x.dropna() for lv, x in L.items()}
    pairs = [("główny", LAYM, RVM), ("", TAILM, RVM), ("", RVM, REF), ("", TAILM, REF), ("", RVM, "GARCH-t"), ("", TAIL, TAILM)]
    rows = []
    for per, when in PERIODS.items():
        for kind, m, b in pairs:
            j = sum(x[when(x.index)][[m, b]] / x[when(x.index)][b].mean() for x in L.values()) / len(LEVELS)
            t = diebold_mariano(j[m], j[b])
            rows.append({"okres": per, "test": kind, "model": m, "odniesienie": b, "n": len(j), "zmiana_pct": 100 * (j[m].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    json.dump({"tests": rows, "theta": pars.assign(month=pars["month"].astype(str)).to_dict("records")}, open(os.path.join(OUT, "garch_midas.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 230)
    T = pd.DataFrame(rows)
    T["wynik"] = [f"{z:+.2f} (p {q:.3f})" for z, q in zip(T["zmiana_pct"], T["p_jednostronne"])]
    print(T.pivot_table(index=["test", "model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).to_string())
    print(D.assign(hit=D["r"] <= D["VaR0.025"]).groupby("model")["hit"].mean().round(4).to_dict())
    print(pars.set_index("month").iloc[::12].round(2).to_string())
    print(f"Gotowe: {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
