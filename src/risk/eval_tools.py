"""Etap 3: mocniejsze testy na gotowych prognozach VaR/ES (var_es.parquet). Bez liczenia nowych modeli.

1. Kiedy: test fluktuacji Giacominiego i Rossiego (2010) - przewaga w oknie kroczącym (30% próby), bez wybierania
   daty podziału; oraz test zależny od stanu (Giacomini i White, 2006): czy przewaga różni się w dniach stresu
   (DVOL powyżej 80. percentyla dotychczasowej historii, jak w src.risk.long_eval).
2. Dla jakiej straty: diagramy Murphy'ego dla pary VaR-ES (Ziegel, Krueger, Jordan i Fasciati, 2020). Każda zgodna
   funkcja straty to mieszanka strat elementarnych z progiem eta; sprawdzamy, dla jakiej części progów H8 wygrywa.
3. Małe próby: Diebold-Mariano z asymptotyką fixed-b (Kiefer i Vogelsang, 2005; Coroneo i Iacone, 2020): okno
   Bartletta sqrt(T), rozkład statystyki z symulacji zamiast normalnego.
4. Bezwzględna kalibracja: test Nolde i Ziegel (2017) dla pary VaR-ES (chi2, 2 st. swobody, HAC).

USTALONE PRZED URUCHOMIENIEM (24.12.2026): porównanie H8 (ogon zależny od nastrojów) vs HAR + rynek; łączna strata FZ0
jak w long_eval; okno 30%; wszystkie wyniki raportowane. Testy opisują wynik główny, nie zastępują go.

Uruchomienie z katalogu głównego repo (CPU, ok. 30 s):
    python -m src.risk.eval_tools
Wynik: data/processed/risk/eval_tools.json
"""
from __future__ import annotations

import json
import os
import time
import warnings

import numpy as np
import pandas as pd

from src.risk.anatomy import PERIODS
from src.risk.long_eval import LEVELS, REF, VAR_ES, _hac_se, stress_flags
from src.risk.placebo import TAIL, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk", "eval_tools.json")
MU = 0.3
MODELS = [REF, TAIL, "HAR + rynek + warstwy", "GARCH-t", "Symulacja historyczna (500 dni)"]


def auto_lags(n: int) -> int:
    return int(np.floor(4 * (n / 100) ** (2 / 9)))


def fluctuation_null(mu: float, reps: int = 5000, steps: int = 1000, seed: int = 0) -> np.ndarray:
    """Minimum po oknach przyrostu ruchu Browna / sqrt(mu): rozkład najsilniejszej przewagi, gdy modele są równe."""
    W = np.cumsum(np.random.default_rng(seed).standard_normal((reps, steps)), 1) / np.sqrt(steps)
    m = int(mu * steps)
    return ((W[:, m:] - W[:, :-m]) / np.sqrt(mu)).min(1)


def fixed_b_null(b: float, reps: int = 5000, steps: int = 400, seed: int = 0) -> np.ndarray:
    e = np.random.default_rng(seed).standard_normal((reps, steps))
    return _t_bartlett(e, max(1, int(b * steps)))


def _t_bartlett(d: np.ndarray, M: int) -> np.ndarray:
    n = d.shape[1]
    m = d.mean(1, keepdims=True)
    e = d - m
    s = (e * e).sum(1) / n
    for k in range(1, M):
        s = s + 2 * (1 - k / M) * (e[:, k:] * e[:, :-k]).sum(1) / n
    return m[:, 0] / np.sqrt(np.maximum(s, 1e-18) / n)


def murphy(P: dict, when, eta_n: int = 60) -> list[dict]:
    out = []
    for lv in LEVELS:
        a, b = P[TAIL], P[REF]
        ix = a.index.intersection(b.index)
        ix = ix[when(ix)]
        r = a.loc[ix, "r"].to_numpy()
        es = np.concatenate([p.loc[ix, f"ES{lv:g}"].to_numpy() for p in (a, b)])
        for eta in np.quantile(es, np.linspace(0.01, 0.99, eta_n)):
            s = []
            for p in (a, b):
                v, e = p.loc[ix, f"VaR{lv:g}"].to_numpy(), p.loc[ix, f"ES{lv:g}"].to_numpy()
                s.append((eta <= e) * ((r <= v) * (v - r) / lv - (v - eta)) + (eta <= r) * (r - eta))
            d = s[0] - s[1]
            out.append({"poziom": lv, "eta": float(eta), "roznica": float(d.mean()), "t": float(d.mean() / _hac_se(d, auto_lags(len(d))))})
    return out


def calibration(p: pd.DataFrame, lv: float) -> dict:
    from scipy.stats import chi2
    r, v, e = (p[c].to_numpy() for c in ("r", f"VaR{lv:g}", f"ES{lv:g}"))
    hit = r <= v
    V = np.column_stack([lv - hit, (e - v + hit * (v - r) / lv) / np.abs(e)])      # drugi warunek w jednostkach ES
    n, m = len(V), V.mean(0)
    E = V - m
    S = E.T @ E / n
    for k in range(1, auto_lags(n) + 1):
        G = E[k:].T @ E[:-k] / n
        S += (1 - k / (auto_lags(n) + 1)) * (G + G.T)
    return {"przekroczenia_pct": 100 * hit.mean(), "ES_blad_wzgl": float(m[1]), "p": float(chi2.sf(n * m @ np.linalg.solve(S, m), 2))}


def main() -> None:
    from scipy.stats import norm
    t0 = time.time()
    D = pd.read_parquet(VAR_ES)
    D = D[D["model"].isin(MODELS)]
    P = {m: g.set_index("date").sort_index() for m, g in D.groupby("model")}
    L = _losses(D)
    L = {lv: x[[TAIL, REF]].dropna() for lv, x in L.items()}
    d_of = lambda when: 100 * sum((x[TAIL] - x[REF])[when(x.index)] / x[REF][when(x.index)].mean() for x in L.values()) / len(LEVELS)
    d = d_of(PERIODS["2021–2026"])
    out = {}
    # 1a. fluktuacje
    n, m = len(d), int(MU * len(d))
    se = _hac_se(d.to_numpy(), auto_lags(n)) * np.sqrt(n)
    stat = d.rolling(m).sum() / (se * np.sqrt(m))
    null = fluctuation_null(MU)
    crit = float(np.quantile(null, 0.05))
    i = stat.idxmin()
    out["fluktuacje"] = {"okno_dni": m, "min_stat": float(stat.min()), "okno_konczy_sie": f"{i:%Y-%m-%d}", "okno_zaczyna_sie": f"{d.index[d.index.get_loc(i) - m + 1]:%Y-%m-%d}",
                         "krytyczna_5pct": crit, "p": float((null <= stat.min()).mean()), "max_stat": float(stat.max()),
                         "seria": {f"{k:%Y-%m-%d}": float(x) for k, x in stat.dropna().iloc[::7].items()}}
    # 1b. zależność od stanu
    stress = stress_flags(d.index).reindex(d.index).fillna(False).astype(bool)
    out["stan"] = []
    for per, when in PERIODS.items():
        x = d_of(when)
        s = stress.reindex(x.index).to_numpy()
        row = {"okres": per, "dni_stresu": int(s.sum()), "stres_pct": float(x[s].mean()), "spokoj_pct": float(x[~s].mean())}
        Z = np.column_stack([np.ones(len(x)), s])
        u = x.to_numpy() - Z @ np.linalg.lstsq(Z, x.to_numpy(), rcond=None)[0]
        g = Z * u[:, None]
        S = g.T @ g
        for k in range(1, auto_lags(len(x)) + 1):
            G = g[k:].T @ g[:-k]
            S += (1 - k / (auto_lags(len(x)) + 1)) * (G + G.T)
        C = np.linalg.inv(Z.T @ Z) @ S @ np.linalg.inv(Z.T @ Z)
        t = (row["stres_pct"] - row["spokoj_pct"]) / np.sqrt(C[1, 1])
        out["stan"].append({**row, "t_roznicy": float(t), "p_roznicy": float(2 * norm.sf(abs(t))), "p_spokoj_jednostronne": float(norm.cdf(row["spokoj_pct"] / np.sqrt(C[0, 0])))})
    # 2. Murphy
    out["murphy"] = {per: murphy(P, PERIODS[per]) for per in ("po ETF", "2021–2026")}
    # 3. fixed-b
    out["fixed_b"] = []
    for per, when in PERIODS.items():
        x = d_of(when).to_numpy()
        M = int(np.sqrt(len(x)))
        t = float(_t_bartlett(x[None], M)[0])
        tn = x.mean() / _hac_se(x, auto_lags(len(x)))
        out["fixed_b"].append({"okres": per, "n": len(x), "zmiana_pct": float(x.mean()), "t_zwykly": float(tn), "p_zwykle": float(norm.cdf(tn)),
                               "t_fixed_b": t, "p_fixed_b": float((fixed_b_null(M / len(x)) <= t).mean())})
    # 4. kalibracja
    out["kalibracja"] = [{"model": m, "okres": per, "poziom": lv, **calibration(P[m][PERIODS[per](P[m].index)], lv)}
                         for m in MODELS for per in ("2021–2026", "po ETF") for lv in LEVELS]
    json.dump(out, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 220)
    print({k: v for k, v in out["fluktuacje"].items() if k != "seria"})
    print(pd.DataFrame(out["stan"]).round(3).to_string(index=False)); print(pd.DataFrame(out["fixed_b"]).round(3).to_string(index=False))
    for per, x in out["murphy"].items():
        x = pd.DataFrame(x)
        print("Murphy", per, x.groupby("poziom").agg(udzial_lepszych=("roznica", lambda s: (s < 0).mean()), min_t=("t", "min"), max_t=("t", "max"),
              istotnie_lepszy=("t", lambda s: (s < -1.645).mean()), istotnie_gorszy=("t", lambda s: (s > 1.645).mean())).round(2).to_string())
    K = pd.DataFrame(out["kalibracja"])
    K["wynik"] = [f"{a:.2f}% (p {b:.3f})" for a, b in zip(K["przekroczenia_pct"], K["p"])]
    print(K.pivot_table(index="model", columns=["okres", "poziom"], values="wynik", aggfunc="first", sort=False).to_string())
    print(f"Gotowe: {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
