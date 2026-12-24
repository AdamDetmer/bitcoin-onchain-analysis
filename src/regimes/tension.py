"""Napięcie między grupami bez patrzenia na cenę (pomysł 4 z pomysly_i_notatki.md, wersja dzienna).

Autoenkoder uczy się, jak zwykle wygląda układ 17 miar nastrojów (tłum, wieloryby, instytucje), i nigdy nie widzi zwrotów ani
zmienności. Im gorzej odtwarza dany dzień, tym bardziej nietypowy układ: to nasza miara napięcia. Potem sprawdzamy, czy nietypowość
mówi coś o ryzyku na jutro.
  Autoenkoder: 17 miar (+17 wskaźników braków) -> 12 -> 3 -> 12 -> 17, uczony z losowo ukrytymi miarami (15%); błąd tylko na miarach
  dostępnych danego dnia; średnia z 5 sieci. Uczony od nowa na początku każdego roku wyłącznie na wcześniejszych dniach.
  Nietypowość = percentyl błędu względem dni z próby uczącej, przekształcony do skali normalnej (bez trendu od liczby miar).

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: ogon VaR/ES zależny od nietypowości (skala i ogon jak w H8, ale z jedną zmienną zamiast czterech) vs HAR + rynek,
    łączna strata FZ0, po 11.01.2024, DM jednostronny, p < 0,05;
  - pomocniczo: nietypowość dodana do H8 vs H8; okresy przed ETF, cały i 2025-2026; prostsza miara (odległość Mahalanobisa) zamiast
    autoenkodera; opisowo cztery typowe układy rynku (mieszanka Gaussa na trzech indeksach i rozrzucie, cała próba) i ryzyko w
    kolejnym dniu;
  - bez strojenia po wyniku.

Uruchomienie z katalogu głównego repo (CPU, ok. 1-2 min):
    python -m src.regimes.tension [--jobs 6]
Wynik: data/processed/regimes/tension.json, tension.parquet
"""
from __future__ import annotations

import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
import torch
from joblib import Parallel, delayed
from scipy.stats import norm
from torch import nn

import src.risk.var_es as V
from src.risk.long_eval import LEVELS, REF, VAR_ES
from src.risk.placebo import SCALE, TAIL, _data, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "regimes")
CORE = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]
AE, MAH = "nietypowosc", "mahalanobis"
SPECS = {"ogon: nietypowość": [AE], "ogon: Mahalanobis": [MAH], "H8 + nietypowość": CORE + [AE]}


def _net(d: int) -> nn.Module:
    return nn.Sequential(nn.Linear(2 * d, 12), nn.Tanh(), nn.Linear(12, 3), nn.Tanh(), nn.Linear(3, 12), nn.Tanh(), nn.Linear(12, d))


def ae_errors(Z: np.ndarray, M: np.ndarray, n_train: int, seed: int, epochs: int = 300) -> np.ndarray:
    torch.manual_seed(seed)
    torch.set_num_threads(1)
    z, m = torch.tensor(Z, dtype=torch.float32), torch.tensor(M, dtype=torch.float32)
    f, g = _net(Z.shape[1]), torch.Generator().manual_seed(seed)
    opt = torch.optim.Adam(f.parameters(), lr=5e-3, weight_decay=1e-4)
    zt, mt = z[:n_train], m[:n_train]
    for _ in range(epochs):
        for b in torch.randperm(n_train, generator=g).split(256):
            keep = mt[b] * (torch.rand(mt[b].shape, generator=g) > 0.15)
            e = (f(torch.cat([zt[b] * keep, keep], 1)) - zt[b]) ** 2 * mt[b]
            loss = e.sum() / mt[b].sum()
            opt.zero_grad(); loss.backward(); opt.step()
    with torch.no_grad():
        return (((f(torch.cat([z * m, m], 1)) - z) ** 2 * m).sum(1) / m.sum(1).clamp(min=1)).numpy()


def to_score(e: np.ndarray, n_train: int) -> np.ndarray:
    ref = np.sort(e[:n_train])
    return norm.ppf(np.clip((np.searchsorted(ref, e) + 0.5) / (n_train + 1), 0.002, 0.998))


def score_year(Z: np.ndarray, M: np.ndarray, n_train: int) -> tuple[np.ndarray, np.ndarray]:
    a = to_score(np.mean([ae_errors(Z, M, n_train, s) for s in range(5)], axis=0), n_train)
    z = Z[:n_train]
    P = np.linalg.pinv(np.cov(z.T) + 0.05 * np.eye(Z.shape[1]))
    d = Z - z.mean(0)
    return a, to_score(np.einsum("ij,jk,ik->i", d, P, d) / M.sum(1).clip(1), n_train)


def month(X, groups, y1, rn, R, Rn, cols, name):
    from src.forecast.models import OLS
    V._vol_specs = lambda g: {SCALE: lambda: OLS(g["har"] + g["rynek"] + cols)}
    V.TAIL_MODELS, V.CORE = {SCALE: name}, cols
    return V._vol_step(X, groups, y1, rn, R, Rn)


def archetypes(X: pd.DataFrame, r_next: pd.Series, var5: pd.Series) -> list[dict]:
    from sklearn.mixture import GaussianMixture
    F = X[CORE]
    z = (F - F.mean()) / F.std()
    lab = GaussianMixture(4, covariance_type="full", n_init=10, random_state=0).fit_predict(z)
    out = []
    for k in range(4):
        s = lab == k
        hit = (r_next <= var5)[s & var5.notna().to_numpy()]
        runs = (np.diff(np.r_[0, s.astype(int), 0]) == 1).sum()
        out.append({"uklad": k + 1, "dni_pct": 100 * s.mean(), "sredni_epizod_dni": s.sum() / runs, **{c: float(z[c][s].mean()) for c in CORE}, "zmiennosc_jutro_pct": float(r_next[s].std()),
                    "5pct_najgorszych_pct": float(r_next[s].quantile(0.05)), "przekroczenia_VaR5_pct": 100 * float(hit.mean()), "dni_VaR": int(len(hit))})
    return out


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    from src.regimes.tension import month as job, score_year as sjob
    from src.risk.anatomy import PERIODS
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    t0 = time.time()
    X, groups, y1, rn, refits, ends = _data()
    zc = [c for c in groups["warstwy"] if c.startswith("z_")]
    M = X[zc].notna().to_numpy(float)
    Z = X[zc].clip(-5, 5).fillna(0).to_numpy()
    years = sorted({R.year for R in refits})
    n_tr = {y: int((X.index < pd.Timestamp(f"{y}-01-01")).sum()) for y in years}
    S = dict(zip(years, Parallel(n_jobs=a.jobs)(delayed(sjob)(Z, M, n_tr[y]) for y in years)))
    print(f"  autoenkodery: {len(years)} lat, {time.time() - t0:.0f} s", flush=True)
    jobs = []
    for R, Rn in zip(refits, ends):                                   # nietypowość z modelu uczonego przed rokiem prognozy
        x = X.copy()
        x[AE], x[MAH] = S[R.year]
        jobs += [(x[x.index < Rn], groups, y1[x.index < Rn], rn[x.index < Rn], R, Rn, cols, name) for name, cols in SPECS.items()]
    D = pd.concat([f for p in Parallel(n_jobs=a.jobs)(delayed(job)(*j) for j in jobs) for f in p]).dropna(subset=["r"])
    B = pd.read_parquet(VAR_ES)
    D = pd.concat([D[D["model"].isin(SPECS)], B[B["model"].isin([REF, TAIL])]], ignore_index=True)
    L = {lv: x.dropna() for lv, x in _losses(D).items()}
    rows = []
    for per, when in PERIODS.items():
        J = sum(x[when(x.index)] / x.loc[when(x.index), REF].mean() for x in L.values()) / len(LEVELS)
        for kind, m, b in [("główny", "ogon: nietypowość", REF), ("", "ogon: Mahalanobis", REF), ("", "H8 + nietypowość", TAIL), ("", "H8 + nietypowość", REF), ("", TAIL, REF)]:
            t = diebold_mariano(J[m], J[b])
            rows.append({"okres": per, "test": kind, "model": m, "odniesienie": b, "n": len(J), "zmiana_pct": 100 * float(J[m].mean() / J[b].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    live = pd.concat([pd.DataFrame({AE: S[y][0], MAH: S[y][1]}, index=X.index)[lambda d: d.index.year == y] for y in years])
    v5 = B[B["model"] == REF].set_index("date")["VaR0.05"].shift(-1, freq="D").reindex(X.index)
    A = archetypes(X, rn, v5)
    top = live[AE].groupby(live.index.to_period("M")).mean().nlargest(8)
    C = live.join(X[CORE + ["iv_dvol"]]).corr()[AE].drop(AE)
    os.makedirs(OUT, exist_ok=True)
    live.reset_index().to_parquet(os.path.join(OUT, "tension.parquet"), index=False)
    json.dump({"tests": rows, "uklady": A, "korelacje": C.to_dict(), "najbardziej_nietypowe_miesiace": {str(k): float(v) for k, v in top.items()}},
              open(os.path.join(OUT, "tension.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 220)
    T = pd.DataFrame(rows)
    T["wynik"] = [f"{z:+.2f} (p {q:.3f})" for z, q in zip(T["zmiana_pct"], T["p_jednostronne"])]
    print(T.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).to_string())
    print(pd.DataFrame(A).round(2).to_string(index=False)); print(C.round(2).to_dict()); print(top.round(2).to_dict())
    print(f"{time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
