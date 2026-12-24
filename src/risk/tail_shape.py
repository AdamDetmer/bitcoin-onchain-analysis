"""Ocena całego lewego ogona prognozy i ogon z samowzbudzającymi się stratami (pomysły IV-16 i IV-12).

Cały ogon (IV-16; Gneiting i Ranjan, 2011; Diks, Panchenko i van Dijk, 2011). Test główny H8 patrzy na trzy poziomy VaR/ES. Tutaj każdy model
wydaje prognozę kwantyli na gęstej siatce (0,5%, 1%, ..., 10%, potem co 5% do 90%). Dla H8 poziomy do 10% zależą od czterech indeksów (ta sama
regresja kwantylowa i te same ograniczenia co w var_es), wyższe są stałe. Dwie miary:
  ogon-CRPS   - średnia strata kwantylowa na poziomach 0,5-10% (CRPS ograniczony do lewego ogona);
  cenzurowana - ujemna cenzurowana log-wiarygodność: poniżej progu liczy się gęstość, powyżej tylko prawdopodobieństwo. Próg = 10. percentyl
                zwrotów z 500 wcześniejszych dni, wspólny dla modeli. Gęstość: dystrybuanta liniowa między kwantylami 0,5; 1; 2,5; 5; 10; 15...%,
                poniżej 0,5% ogon wykładniczy o średniej z próby uczącej.

Hawkes-POT (IV-12; Chavez-Demoulin i in., 2005; arXiv 2202.01043). Strata standaryzowana sigmą HAR + rynek; przekroczenia 85. percentyla
przychodzą seriami: intensywność = mu + eta * średnia wykładnicza przeszłych przekroczeń (rozpad b), a skala rozkładu Pareto rośnie z pobudzeniem.
Parametry co miesiąc z całej przeszłości (największa wiarygodność). Poniżej progu rozkład empiryczny.
Kontrola: ta sama konstrukcja z eta = 0 i stałą skalą (POT bez wzbudzania), żeby oddzielić samo wzbudzanie od zysku z Pareto.

USTALONE PRZED URUCHOMIENIEM (24.12.2026), DM jednostronny, p < 0,05:
  - IV-16, test główny: H8 vs HAR + rynek, ogon-CRPS, po 11.01.2024; pomocniczo miara cenzurowana, inne okresy i model z samą skalą;
  - IV-12, test główny: Hawkes-POT vs HAR + rynek, łączna strata FZ0, 2021-2026 (cel: seryjne straty w kryzysie, gdzie H8 przegrywa);
    pomocniczo vs POT bez wzbudzania, w dniach stresu, po ETF i H8 vs Hawkes-POT.
Model z prerejestracji się nie zmienia, niezależnie od wyniku.

POPRAWKA PO PIERWSZYM URUCHOMIENIU (24.12.2026): jądro b*exp(-b*wiek) w czasie dyskretnym znika przy dużym b, więc dopasowanie uciekało na brzeg
(b ok. 9, eta = 0). Teraz wagi (1-k)*k^wiek, k = exp(-b), sumują się do 1. Pierwsza wersja: Hawkes-POT vs HAR + rynek -0,38% (p = 0,29).

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.risk.tail_shape [--jobs 6]
Wynik: data/processed/risk/tail_shape.json
"""
from __future__ import annotations

import argparse
import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.optimize import minimize
from scipy.signal import lfilter
from scipy.stats import norm

import src.risk.var_es as V
from src.risk.anatomy import PERIODS
from src.risk.long_eval import LEVELS, REF, VAR_ES, stress_flags
from src.risk.placebo import SCALE, TAIL, _data, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk", "tail_shape.json")
LOW = np.round(np.arange(0.005, 0.1001, 0.005), 4)
GRID = np.round(np.r_[LOW, np.arange(0.15, 0.901, 0.05)], 4)
DENS = np.isin(GRID, [0.005, 0.01, 0.025, 0.05]) | (GRID >= 0.1)               # rzadsza siatka gęstości: bez ostrych skoków
HAWKES, POT = "Hawkes-POT", "POT bez wzbudzania"
U = 0.85


# --- Hawkes-POT -------------------------------------------------------------------------------------------------------------------------------

def excitation(hit: np.ndarray, b: float) -> np.ndarray:
    """Pobudzenie na dzień i z przekroczeń z dni 0..i-1 (rekurencyjnie); długość n + 1, ostatni element to prognoza."""
    k = np.exp(-b)
    return np.r_[0.0, lfilter([1 - k], [1.0, -k], np.asarray(hit, float))]


def fit_hawkes(x: np.ndarray, u: float, on: bool) -> np.ndarray:
    """x - standaryzowane straty; zwraca mu, eta, b, skala0, skala1, xi."""
    hit, e, p = x > u, np.maximum(x - u, 0), float((x > u).mean())

    def unpack(t):
        t = np.clip(t, -12, 6)
        return (np.exp(t[0]), np.exp(t[1]) if on else 0.0, np.exp(t[2]), np.exp(t[3]), np.exp(t[4]) if on else 0.0, 0.8 / (1 + np.exp(-t[5])))

    def nll(t):
        mu, eta, b, s0, s1, xi = unpack(t)
        a = excitation(hit, b)[:-1]
        lam = mu + eta * a
        s = (s0 + s1 * a)[hit]
        return lam[~hit].sum() - np.log(-np.expm1(-lam[hit]) + 1e-12).sum() + (np.log(s) + (1 / xi + 1) * np.log1p(xi * e[hit] / s)).sum()

    m = np.log(e[hit].mean())
    best = min((minimize(nll, [np.log(p * f), np.log(max(1 - f, 0.05)), np.log(b), m, m - 1, -1.5], method="Nelder-Mead", options={"maxiter": 2500, "maxfev": 2500, "xatol": 1e-3, "fatol": 1e-3})
                for f, b in ([(0.6, 0.1), (0.8, 0.5)] if on else [(0.95, 0.1)])), key=lambda r: r.fun)
    return np.array(unpack(best.x))


def pot_quantiles(par: np.ndarray, a: float, u: float, body: np.ndarray) -> tuple[list, list]:
    """Kwantyle i średnia ogona standaryzowanej straty; body - posortowane straty poniżej progu."""
    mu, eta, _, s0, s1, xi = par
    P, s = -np.expm1(-(mu + eta * a)), s0 + s1 * a
    q, es = [], []
    for lv in LEVELS:
        if lv < P:
            x = u + s / xi * ((lv / P) ** (-xi) - 1)
            q.append(x), es.append((x + s - xi * u) / (1 - xi))
        else:
            x = np.quantile(body, 1 - (lv - P) / (1 - P))
            m = body[body >= x].mean()
            q.append(x), es.append((P * (u + s / (1 - xi)) + (lv - P) * m) / lv)
    return q, es


# --- prognozy na jeden miesiąc ---------------------------------------------------------------------------------------------------------------

def step(data, R, Rn) -> tuple[list, list]:
    from sklearn.linear_model import QuantileRegressor
    from src.forecast.models import OLS
    X, groups, y1, rn, _, _ = data
    i = X.index
    train, seg = i <= R - pd.Timedelta(days=2), (i >= R - pd.Timedelta(days=1)) & (i <= Rn - pd.Timedelta(days=2))
    fd, ok = i[seg] + pd.Timedelta(days=1), train & y1.notna().to_numpy()
    grids, var = [], []
    for name, cols in ((REF, groups["har"] + groups["rynek"]), (SCALE, groups["har"] + groups["rynek"] + V.CORE)):
        m = OLS(cols).fit(X[ok], y1[ok].to_numpy())
        s_tr, sig = np.sqrt(m.predict_var(X[train])), np.sqrt(m.predict_var(X[seg]))
        z = (rn[train] / s_tr).to_numpy()
        keep = np.isfinite(z)
        z = z[keep]
        q0 = np.quantile(z, GRID)
        exc = float(q0[0] - z[z <= q0[0]].mean())                                # średnie przekroczenie poniżej 0,5%
        put = lambda n, Q: grids.append(pd.DataFrame(sig[:, None] * Q, columns=GRID).assign(date=fd, model=n, r=rn[seg].to_numpy(), exc=sig * exc))
        put(name, np.tile(q0, (len(sig), 1)))
        if name == SCALE:
            F = X[V.CORE]
            mu, sd = F[train].mean(), F[train].std()
            A, B = (((F[k] - mu) / sd).fillna(0).to_numpy() for k in (train, seg))
            Q = np.tile(q0, (len(sig), 1))
            for j, lv in enumerate(LOW):
                Q[:, j] = np.clip(QuantileRegressor(quantile=lv, alpha=0.0, solver="highs").fit(A[keep], z).predict(B), 2 * q0[j], 0.5 * q0[j])
            put(TAIL, np.sort(Q, axis=1))
        else:
            x, xs = -z, -(rn[seg].to_numpy() / sig)
            u = np.quantile(x, U)
            body = np.sort(x[x <= u])
            for n, on in ((HAWKES, True), (POT, False)):
                par = fit_hawkes(x, u, on)
                a = excitation(np.r_[x, xs] > u, par[2])[len(x):len(x) + len(xs)]     # pobudzenie znane przed dniem prognozowanym
                T = np.array([np.r_[pot_quantiles(par, v, u, body)] for v in a])
                var.append(pd.DataFrame(-sig[:, None] * T.reshape(len(a), -1), columns=[f"{k}{lv:g}" for k in ("VaR", "ES") for lv in LEVELS])
                           .assign(date=fd, model=n, r=rn[seg].to_numpy(), sigma=sig, eta=par[1], rozpad=par[2], xi=par[5]))
    return grids, var


# --- miary ogona -----------------------------------------------------------------------------------------------------------------------------

def tail_crps(g: pd.DataFrame) -> pd.Series:
    Q, y = g[list(LOW)].to_numpy(), g["r"].to_numpy()[:, None]
    return pd.Series(2 * ((LOW - (y < Q)) * (y - Q)).mean(1), index=g.index)


def censored(g: pd.DataFrame, thr: pd.Series) -> pd.Series:
    """Ujemna cenzurowana log-wiarygodność z dystrybuanty liniowej między kwantylami i ogona wykładniczego."""
    A, out = GRID[DENS], np.full(len(g), np.nan)
    for k, (q, y, e, t) in enumerate(zip(g[list(A)].to_numpy(), g["r"], g["exc"], thr.reindex(g.index))):
        if not np.isfinite(t):
            continue
        q = q + np.arange(len(q)) * 1e-4 * e                                     # rozdzielenie równych kwantyli
        cdf = lambda v: A[0] * np.exp((v - q[0]) / e) if v < q[0] else float(np.interp(v, q, A))
        if y >= t:
            out[k] = -np.log(max(1 - cdf(t), 1e-6))
        elif y < q[0]:
            out[k] = -np.log(A[0] / e) - (y - q[0]) / e
        else:
            j = min(max(np.searchsorted(q, y), 1), len(q) - 1)
            out[k] = -np.log((A[j] - A[j - 1]) / (q[j] - q[j - 1]))
    return pd.Series(out, index=g.index)


def main() -> None:
    from src.regimes.evaluation import diebold_mariano, kupiec
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    from src.risk.tail_shape import step as _step                                # joblib: funkcja z modułu, nie z __main__
    data = _data()
    parts = Parallel(n_jobs=a.jobs)(delayed(_step)(data, R, Rn) for R, Rn in zip(data[4], data[5]))
    G = pd.concat([f for p in parts for f in p[0]]).dropna(subset=["r"])
    H = pd.concat([f for p in parts for f in p[1]]).dropna(subset=["r"])
    old = pd.read_parquet(VAR_ES)
    old = old[old["model"].isin([REF, TAIL])]
    chk = G[G["model"] == TAIL].set_index("date")[0.025] - old[old["model"] == TAIL].set_index("date")["VaR0.025"]
    print(f"kontrola: maks. różnica VaR 2,5% z siatki i z var_es: {chk.abs().max():.4f}, mediana {chk.abs().median():.4f}")
    stress = lambda i: stress_flags(i).astype(bool).to_numpy()
    PER = dict(PERIODS) | {"stres": stress}
    rows = []

    def add(point, kind, measure, per, L, m, b, scale=True):
        d = L[[m, b]].dropna()
        d = d[PER[per](d.index)]
        t = diebold_mariano(d[m], d[b])
        rows.append({"pomysl": point, "test": kind, "miara": measure, "okres": per, "model": m, "odniesienie": b, "n": len(d),
                     "zmiana": 100 * float(d[m].mean() / d[b].mean() - 1) if scale else float((d[m] - d[b]).mean()), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})

    P = {m: g.set_index("date").sort_index() for m, g in G.groupby("model")}
    r = P[REF]["r"]
    hist = (100 * pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()["log_return"])
    thr = hist.rolling(500, min_periods=400).quantile(0.10).shift(1).reindex(r.index)
    C, S = pd.DataFrame({m: tail_crps(g) for m, g in P.items()}), pd.DataFrame({m: censored(g, thr) for m, g in P.items()})
    for per in ("po ETF", "2021–2026", "przed ETF", "test 2025–2026", "stres"):
        for m, b in ((TAIL, REF), (SCALE, REF), (TAIL, SCALE)):
            main_ = per == "po ETF" and (m, b) == (TAIL, REF)
            add("IV-16", "główny" if main_ else "", "ogon-CRPS (%)", per, C, m, b)
            add("IV-16", "", "cenzurowana (log)", per, S, m, b, scale=False)
    A = pd.concat([old, H], ignore_index=True)
    L = _losses(A)
    for per, m, b in [("2021–2026", HAWKES, REF), ("2021–2026", HAWKES, POT), ("2021–2026", POT, REF), ("stres", HAWKES, REF), ("stres", HAWKES, POT), ("stres", HAWKES, TAIL),
                      ("po ETF", HAWKES, REF), ("po ETF", TAIL, HAWKES), ("2021–2026", TAIL, HAWKES)]:
        x = {lv: l[[m, b]].dropna() for lv, l in L.items()}
        x = {lv: l[PER[per](l.index)] for lv, l in x.items()}
        add("IV-12", "główny" if (per, m, b) == ("2021–2026", HAWKES, REF) else "", "FZ0 (%)", per, sum(l / l[b].mean() for l in x.values()) / len(LEVELS), m, b)
    cov = [{"model": m, "poziom": lv, "przekroczenia_pct": 100 * float(h.mean()), "p_kupiec": kupiec(h.to_numpy(), lv)} for m, g in A.groupby("model") for lv in LEVELS for h in [g["r"] <= g[f"VaR{lv:g}"]]]
    par = H[H["model"] == HAWKES].groupby("date")[["eta", "rozpad", "xi"]].first()
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print(pd.DataFrame(cov).pivot(index="model", columns="poziom", values="przekroczenia_pct").round(2).to_string())
    print("parametry Hawkesa, mediany w latach:\n", par.groupby(par.index.year).median().round(3).to_string())
    json.dump({"tests": rows, "coverage": cov, "hawkes": par.groupby(par.index.year).median().round(4).reset_index().to_dict("records")}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    pd.set_option("display.width", 220)
    main()
