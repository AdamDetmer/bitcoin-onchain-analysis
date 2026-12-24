"""H8 - czy wynik powtarza się w modelach, których używają inni.

Nasz wynik ("nastroje poprawiają VaR/ES po ETF-ach") pochodzi z jednej rodziny: HAR + regresja kwantylowa.
Tu sprawdzamy cztery klasy modeli z literatury, każdą w parze: bez nastrojów i z nastrojami czterech warstw
(CORE: tłum, wieloryby, instytucje, rozrzut), przy tym samym schemacie uczenia (co miesiąc od 01.2021):

  1. GAS-1F     - jednoczynnikowy model GAS dla VaR i ES (Patton, Ziegel i Chen, 2019), estymacja minimalizacją FZ0;
  2. ES-CAViaR  - v_t = b0 + b1 * zmienność zrealizowana_{t-1} + b2 * v_{t-1}, ES = (1 + e^g) * VaR (Taylor, 2019;
                  tu z RV zamiast |zwrotu|, żeby punkt odniesienia był mocny);
  3. Las        - las kwantylowy w stylu GRF (Athey, Tibshirani i Wager, 2019; dla krypto: Buse, Görgen i Schienle,
                  arXiv 2203.08224): uczciwe drzewa, min. 20 obserwacji w liściu, podział na wskaźnikach przekroczenia
                  kwantyli; VaR i ES z ważonego rozkładu zwrotów. Własna implementacja przybliżona: kwantyle do
                  podziału są liczone raz dla całej próby, a nie w każdym węźle jak w pakiecie grf;
  4. Las na z   - ten sam las, ale na zwrotach standaryzowanych prognozą HAR + rynek (skala z HAR, ogon z lasu).
Nastroje wchodzą liniowo do równania stanu (1, 2) albo jako dodatkowe zmienne lasu (3, 4). W lesie zmienne
bazowe to HAR + rynek.

USTALONE PRZED URUCHOMIENIEM (22.12.2026):
  - test główny: średnia (równe wagi) czterech modeli Z nastrojami vs średnia czterech BEZ nastrojów, łączna strata
    FZ0 z trzech poziomów (jak src.risk.long_eval), okres po 11.01.2024, Diebold-Mariano jednostronny, próg 5%;
  - pomocniczo: cały okres 2021-2026 i cztery pary osobno z korektą Romano-Wolfa; opisowo: przed ETF, 2025-2026;
  - żadnych zmian ustawień po obejrzeniu wyników; każda para trafia do raportu, także przegrana;
  - gdy test główny wyjdzie dodatnio, powtarzamy go z fałszywym (przesuniętym w czasie) tłumem.
Zmiana po próbie technicznej na 2 pierwszych miesiącach (przed policzeniem jakichkolwiek strat i testów): GAS na
poziomie 1% dawał VaR rzędu -1444%, dlatego VaR obu modeli rekurencyjnych jest ograniczony do 0,2-4 x kwantyla
bezwarunkowego z próby uczącej (tak samo z nastrojami i bez; w estymacji i w prognozie).
Analiza eksploracyjna, dodana po głównej ocenie H8 - sprawdza odporność na wybór klasy modelu.

Druga część (combo): łączenie HAR z modelem foundation pół na pół (Brini, arXiv 2607.05291: na 50 aktywach bez
krypto średnia Log-HAR i małego modelu foundation była najlepsza). Ustalone z góry dwie mieszanki (średnia
prognoz zmienności): HAR + Chronos-2 vs HAR oraz HAR + rynek + Chronos-2 vs HAR + rynek; QLIKE, h = 1, 7, 30.

Uruchomienie z katalogu głównego repo (tylko CPU):
    python -m src.risk.literature [--jobs 4]
Wynik: data/processed/risk/literature.parquet (prognozy), literature.json (testy)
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

from src.risk.long_eval import ETF, LEVELS, REF, TEST, VAR_ES
from src.risk.var_es import CORE, _rows

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
FAMILIES = ["GAS-1F", "ES-CAViaR (RV)", "Las kwantylowy", "Las na z"]
WITH = " + nastroje"
AVG = "Średnia czterech"
TREES, LEAF = 500, 20
BIG = 1e6
LO, HI = 0.2, 4.0            # VaR w modelach rekurencyjnych: od 0,2 do 4 x bezwarunkowy kwantyl z próby uczącej


# --- modele rekurencyjne: GAS-1F i ES-CAViaR ------------------------------------------------------

@njit(cache=True)
def _filter(kind, a, b, c0, beta, gam, delta, r, rv, X, lv, v0):
    """v[t], e[t] = prognoza na dzień t+1 z informacji do dnia t."""
    n = len(r)
    v, e = np.empty(n), np.empty(n)
    if kind == 0:                                              # GAS: v = a exp(k), e = b exp(k), b < a < 0
        k = 0.0
        vp, ep = a, b
        for t in range(n):
            s = ((r[t] / ep) / lv if r[t] <= vp else 0.0) - 1.0
            k = beta * k + gam * s
            for j in range(X.shape[1]):
                k += delta[j] * X[t, j]
            k = min(max(k, np.log(LO * v0 / a)), np.log(HI * v0 / a))
            vp, ep = a * np.exp(k), b * np.exp(k)
            v[t], e[t] = vp, ep
    else:                                                      # ES-CAViaR: a = stosunek ES/VaR (> 1)
        vp = v0
        for t in range(n):
            vp = c0 + gam * rv[t] + beta * vp
            for j in range(X.shape[1]):
                vp += delta[j] * X[t, j]
            vp = min(max(vp, HI * v0), LO * v0)
            v[t], e[t] = vp, a * vp
    return v, e


@njit(cache=True)
def _fz0(y, v, e, lv, burn):
    s = 0.0
    for t in range(burn, len(y)):
        h = (v[t] - y[t]) / lv if y[t] <= v[t] else 0.0
        s += -h / e[t] + v[t] / e[t] + np.log(-e[t]) - 1.0
    return s / (len(y) - burn)


def _sig(x):
    return 1 / (1 + np.exp(-np.clip(x, -30, 30)))


def _unpack(kind, p):
    if kind == 0:
        b = -np.exp(np.clip(p[0], -5, 5))
        return b * _sig(p[1]), b, 0.0, _sig(p[2]), p[3], p[4:]
    return 1 + np.exp(np.clip(p[0], -10, 3)), 0.0, p[1], _sig(p[2]), p[3], p[4:]


def fit_recursive(kind, r, rv, X, y, lv):
    """Minimalizacja średniej FZ0 (Nelder-Mead, kilka startów; model z nastrojami startuje też z rozwiązania bez)."""
    q = np.quantile(y, lv)
    es = y[y <= q].mean()
    none = np.zeros((len(r), 0))

    def obj(p, Z):
        v, e = _filter(kind, *_unpack(kind, p), r, rv, Z, lv, q)
        f = _fz0(y, v, e, lv, 30)
        return f if np.isfinite(f) else BIG

    lr = lambda x: np.log(x / (1 - x))
    if kind == 0:
        starts = [[np.log(-es), lr(q / es), lr(b), g] for b in (0.9, 0.97, 0.995) for g in (0.005, 0.02, 0.06)]
    else:
        m = rv.mean()
        starts = [[np.log(es / q - 1), 0.1 * q * (1 - b), lr(b), 0.9 * q * (1 - b) / m] for b in (0.05, 0.3, 0.6, 0.85, 0.95)]

    def best(st, Z, keep=3):
        st = sorted((np.asarray(s, float) for s in st), key=lambda s: obj(s, Z))[:keep]
        res = []
        for s in st:
            for _ in range(2):                                 # ponowny start z rozwiązania: NM lubi utknąć
                o = minimize(obj, s, args=(Z,), method="Nelder-Mead",
                             options={"maxiter": 400 * len(s), "maxfev": 400 * len(s), "xatol": 1e-4, "fatol": 1e-7})
                s = o.x
            res.append((o.fun, s))
        return min(res, key=lambda t: t[0])[1]

    p0 = best(starts, none)
    k = X.shape[1]
    step = 0.01 if kind == 0 else 0.05 * abs(q)
    rng = np.random.default_rng(0)
    p1 = best([np.r_[p0, np.zeros(k)]] + [np.r_[p0, step * rng.standard_normal(k)] for _ in range(6)], X)
    return p0, p1, q


# --- las kwantylowy ----------------------------------------------------------------------------

def forest_quantiles(Ftr, y, Fse, seed: int) -> tuple[dict, dict]:
    """Uczciwy las: każde drzewo losuje połowę próby, na jednej jej połowie buduje podziały, drugą wypełnia liście.
    Wagi obserwacji = średni udział we wspólnych liściach; VaR = ważony kwantyl, ES = ważona średnia pod nim."""
    from sklearn.tree import DecisionTreeRegressor
    n = len(y)
    H = np.column_stack([(y <= np.quantile(y, lv)) / np.sqrt(lv * (1 - lv)) for lv in LEVELS])
    rng = np.random.default_rng(seed)
    W = np.zeros((len(Fse), n))
    for _ in range(TREES):
        sub = rng.choice(n, n // 2, replace=False)
        build, fill = sub[: len(sub) // 2], sub[len(sub) // 2:]
        t = DecisionTreeRegressor(min_samples_leaf=LEAF, max_features="sqrt", random_state=int(rng.integers(2**31))).fit(Ftr[build], H[build])
        M = t.apply(Fse)[:, None] == t.apply(Ftr[fill])[None, :]
        c = M.sum(axis=1, keepdims=True)
        W[:, fill] += np.where(c > 0, M / np.maximum(c, 1), 1 / len(fill))
    W /= W.sum(axis=1, keepdims=True)
    o = np.argsort(y)
    ys, C = y[o], np.cumsum(W[:, o], axis=1)
    V, E = {}, {}
    for lv in LEVELS:
        i = np.minimum((C < lv).sum(axis=1), n - 1)
        V[lv] = ys[i]
        E[lv] = np.array([(W[j, o[: k + 1]] @ ys[: k + 1]) / C[j, k] for j, k in enumerate(i)])
    return V, E


# --- jeden miesiąc -----------------------------------------------------------------------------

def _ordered(V: dict, E: dict) -> tuple[dict, dict]:
    v = np.sort(np.column_stack([V[lv] for lv in LEVELS]), axis=1)
    e = np.minimum(np.sort(np.column_stack([E[lv] for lv in LEVELS]), axis=1), v)
    e = np.minimum(e, -0.05)
    return {lv: v[:, i] for i, lv in enumerate(LEVELS)}, {lv: e[:, i] for i, lv in enumerate(LEVELS)}


def step(X, groups, y1, r, rn, rv, R, Rn, models=(0, 1, 2, 3), only_crowd: bool = False) -> list[pd.DataFrame]:
    from src.forecast.models import OLS
    idx = X.index
    train = np.asarray(idx <= R - pd.Timedelta(days=2)) & np.isfinite(rn.to_numpy())
    seg = np.asarray((idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2)))
    fd, rs = idx[seg] + pd.Timedelta(days=1), rn[seg].to_numpy()
    base, full = groups["har"] + groups["rynek"], groups["har"] + groups["rynek"] + CORE
    Z = ((X[full] - X.loc[train, full].mean()) / X.loc[train, full].std().replace(0, 1)).fillna(0)
    y = rn.to_numpy()
    out = []

    def add(name, V, E):
        V, E = _ordered(V, E)
        out.append(_rows(fd, name, rs, np.nan, V, E))

    n_tr = int(np.flatnonzero(train).max()) + 1
    upto = int(np.flatnonzero(seg).max()) + 1
    rr, vv, C = r.to_numpy()[:upto].copy(), rv.to_numpy()[:upto].copy(), Z[CORE].to_numpy()[:upto].copy()
    none = np.zeros((upto, 0))
    for kind in (k for k in (0, 1) if k in models):
        V, E = ({}, {}), ({}, {})
        for lv in LEVELS:
            p0, p1, q = fit_recursive(kind, rr[:n_tr], vv[:n_tr], C[:n_tr], y[:n_tr].copy(), lv)
            for j, (p, M) in enumerate([(p0, none), (p1, C)]):
                v, e = _filter(kind, *_unpack(kind, p), rr, vv, M, lv, q)
                V[j][lv], E[j][lv] = v[seg[:upto]], e[seg[:upto]]
        for j, suf in enumerate(["", WITH]):
            if j or not only_crowd:
                add(FAMILIES[kind] + suf, V[j], E[j])

    ok = train & y1.notna().to_numpy()
    m = OLS(base).fit(X[ok], y1[ok].to_numpy())
    s = np.sqrt(m.predict_var(X))
    seed = R.year * 100 + R.month
    for cols, suf in [(base, ""), (full, WITH)]:
        if only_crowd and not suf:
            continue
        F = Z[cols].to_numpy()
        if 2 in models:
            V, E = forest_quantiles(F[train], y[train], F[seg], seed)
            add(FAMILIES[2] + suf, V, E)
        if 3 in models:
            V, E = forest_quantiles(F[train], y[train] / s[train], F[seg], seed)
            add(FAMILIES[3] + suf, {k: x * s[seg] for k, x in V.items()}, {k: x * s[seg] for k, x in E.items()})
    return out


def data():
    from src.forecast.features import build
    from src.risk.var_es import OOS_START
    X, groups, T = build()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    ret = (100 * panel["log_return"]).loc[X.index.min():]
    rv = (100 * panel["rv"]).reindex(X.index).ffill().bfill()
    refits = list(pd.date_range(OOS_START, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]
    return X, groups, T["y1"], ret.reindex(X.index).fillna(0), ret.shift(-1).reindex(X.index), rv, refits, ends


def average(D: pd.DataFrame, names: list[str], label: str) -> pd.DataFrame:
    cols = [f"{k}{lv:g}" for k in ("VaR", "ES") for lv in LEVELS]
    A = D[D["model"].isin(names)].groupby("date")[["r"] + cols].mean().reset_index()
    return A.assign(model=label, sigma=np.nan)


def with_averages(D: pd.DataFrame) -> pd.DataFrame:
    return pd.concat([D, average(D, FAMILIES, AVG), average(D, [f + WITH for f in FAMILIES], AVG + WITH)], ignore_index=True)


def joint(D: pd.DataFrame) -> pd.DataFrame:
    """Łączna strata FZ0 (dni x modele), poziomy dzielone przez średnią stratę HAR + rynek; wspólne dni."""
    from src.regimes.evaluation import fz0_loss
    P = {m: g.set_index("date").sort_index() for m, g in D.groupby("model")}
    L = {lv: pd.DataFrame({m: fz0_loss(g["r"], g[f"VaR{lv:g}"], g[f"ES{lv:g}"], lv) for m, g in P.items()}).dropna() for lv in LEVELS}
    return sum(L[lv] / L[lv][REF].mean() for lv in LEVELS) / len(LEVELS)


def combo() -> list[dict]:
    from src.regimes.evaluation import diebold_mariano
    d = "data/processed/forecast/"
    P = pd.concat([pd.read_parquet(d + "preds.parquet"), pd.read_parquet(d + "preds_deep.parquet")])
    rows = []
    for (h, sch), g in P.groupby(["h", "scheme"]):
        W = g.pivot(index="date", columns="model", values="pred_var")
        y = np.exp(g.groupby("date")["y"].first())
        for b in ("HAR", REF):
            c = "Chronos-2: sama zmienność"
            x = pd.DataFrame({"y": y, "b": W[b], "c": W[c]}).dropna()
            x["m"] = ((np.sqrt(x["b"]) + np.sqrt(x["c"])) / 2) ** 2
            q = {k: np.log(x[k]) + x["y"] / x[k] for k in ("b", "c", "m")}
            reg = {k: (s - np.log(x["y"]) - 1).mean() for k, s in q.items()}     # QLIKE z zerem dla prognozy idealnej
            t = diebold_mariano(q["m"], q["b"], lags=max(h - 1, 7))
            rows.append({"h": h, "schemat": sch, "baza": b, "n": len(x), "qlike_baza": reg["b"], "qlike_chronos": reg["c"],
                         "qlike_mieszanka": reg["m"], "zmiana_pct": 100 * (reg["m"] / reg["b"] - 1), "t": t["DM"], "p": t["p"]})
    return rows


def main() -> None:
    from scipy.stats import norm
    from src.regimes.evaluation import diebold_mariano, kupiec, model_confidence_set
    from src.risk.long_eval import romano_wolf
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--months", type=int, default=0, help="tylko pierwsze N miesięcy (próba techniczna, bez testów)")
    a = ap.parse_args()
    t0 = time.time()
    X, groups, y1, r, rn, rv, refits, ends = data()
    todo = list(zip(refits, ends))[: a.months or None]
    parts = Parallel(n_jobs=a.jobs, verbose=1)(delayed(step)(X, groups, y1, r, rn, rv, R, Rn) for R, Rn in todo)
    D = pd.concat([f for p in parts for f in p], ignore_index=True).dropna(subset=["r"])
    if a.months:
        print(D.groupby("model")[["VaR0.01", "VaR0.05", "ES0.05"]].describe().T.to_string())
        print(f"próba: {time.time() - t0:.0f} s")
        return
    D = with_averages(D)
    D.to_parquet(os.path.join(OUT, "literature.parquet"), index=False)

    old = pd.read_parquet(VAR_ES)
    ours = [REF, "HAR + rynek + warstwy, ogon zależny od niezgody", "GARCH-t", "Symulacja historyczna (500 dni)"]
    J = joint(pd.concat([D, old[old["model"].isin(ours)]], ignore_index=True))
    periods = {"po ETF": J.index >= ETF, "2021–2026": np.ones(len(J), bool), "przed ETF": J.index < ETF, "test 2025–2026": J.index >= TEST}
    pairs = [(f + WITH, f) for f in [AVG] + FAMILIES] + [(m, REF) for m in [AVG, AVG + WITH] + FAMILIES + [f + WITH for f in FAMILIES]]
    tests = []
    for pn, mask in periods.items():
        x = J[mask]
        rw = romano_wolf(pd.DataFrame({f: x[f + WITH] - x[f] for f in FAMILIES}))
        for m, b in pairs:
            t = diebold_mariano(x[m], x[b])
            tests.append({"okres": pn, "model": m, "odniesienie": b, "n": len(x), "zmiana_pct": 100 * (x[m].mean() / x[b].mean() - 1),
                          "t": t["DM"], "p_dwustronne": t["p"], "p_jednostronne": float(norm.cdf(t["DM"])),
                          "p_rw": float(rw.loc[b, "p_rw"]) if b in FAMILIES else None})
    cover = []
    for m, g in D.groupby("model"):
        for pn, g2 in [("2021–2026", g), ("po ETF", g[g["date"] >= ETF])]:
            for lv in LEVELS:
                h = (g2["r"] <= g2[f"VaR{lv:g}"]).to_numpy()
                cover.append({"model": m, "okres": pn, "poziom": lv, "przekroczenia_pct": 100 * h.mean(), "p_kupiec": kupiec(h, lv)})
    mix = combo()
    mcs = {pn: model_confidence_set(J[mask]) for pn, mask in periods.items() if pn in ("po ETF", "2021–2026")}
    json.dump({"tests": tests, "coverage": cover, "combo": mix, "mcs": {k: str(v) for k, v in mcs.items()}},
              open(os.path.join(OUT, "literature.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 220)
    T = pd.DataFrame(tests)
    main_row = T[(T["okres"] == "po ETF") & (T["model"] == AVG + WITH) & (T["odniesienie"] == AVG)].iloc[0]
    print(f"TEST GŁÓWNY: {main_row['zmiana_pct']:+.2f}%, t = {main_row['t']:.2f}, p jednostronne = {main_row['p_jednostronne']:.4f}")
    print(T.round(4).to_string(index=False))
    print(pd.DataFrame(cover).pivot(index="model", columns=["okres", "poziom"], values="przekroczenia_pct").round(2).to_string())
    print(pd.DataFrame(mix).round(4).to_string(index=False))
    for k, v in mcs.items():
        print("MCS", k, "\n", v)
    print(f"Gotowe: {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
