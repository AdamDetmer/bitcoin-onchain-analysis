"""Ryzyko wyczytane z cen opcji (Deribit) jako rywal H8: czy nastroje dodają coś ponad to, co rynek opcji już wie o ogonie.

Krok 1 (raz na dzień t, transakcje z doby UTC t): uśmiech zmienności dla krótkich terminów (0,5-10 dni),
    log(iv) = a_termin + b k + c k^2,  k = log(K/S) / (iv_dnia * sqrt(T)),
poziom a z terminów 0,9-4 dni (obejmujących dzień t+1). Z uśmiechu gęstość neutralna wobec ryzyka (Breeden
i Litzenberger, 1978) dla horyzontu 1 dnia i jej kwantyle oraz ES. Poza zakresem cen wykonania z transakcji - płasko.
Krok 2 (co miesiąc od 01.2021, tylko przeszłość): "opcje skalibrowane" = surowy kwantyl x stały mnożnik z próby uczącej
(rynek opcji zawiera premię za ryzyko, więc surowy VaR nie musi mieć właściwej częstości przekroczeń).
Krok 3: ogon modelu HAR + rynek zależny od kształtu uśmiechu (nachylenie b, krzywizna c, krótki termin względem DVOL),
od nastrojów czterech warstw albo od obu - ta sama regresja kwantylowa co w H8.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: ogon "opcje + nastroje" vs ogon "opcje" (skala HAR + rynek), łączna strata FZ0, po 11.01.2024,
    DM jednostronny, p < 0,05 = "nastroje dodają informację ponad rynek opcji";
  - pomocniczo: H8 vs opcje skalibrowane, opcje skalibrowane vs HAR + rynek, ogon "opcje" vs HAR + rynek; wspólne dni;
  - bez zmiany zmiennych i zakresu terminów po obejrzeniu wyników strat.
DODANE PO OBEJRZENIU WYNIKÓW: średnia prognoz "opcje + H8" vs średnia "opcje + HAR + rynek" (czy nastroje pomagają
komuś, kto już korzysta z opcji; odniesienie też jest średnią, więc sam zysk z uśredniania się znosi).

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min; krok 1 zapisany w cache):
    python -m src.risk.option_tail [--jobs 6] [--rebuild]
Wynik: data/processed/risk/option_density.parquet, option_tail.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.stats import norm

from src.risk.anatomy import PERIODS
from src.risk.long_eval import LEVELS, REF, VAR_ES
from src.risk.placebo import TAIL, _data, _losses

warnings.filterwarnings("ignore")
TRADES = os.path.join("data", "raw", "market", "deribit_trades")
DENS = os.path.join("data", "processed", "risk", "option_density.parquet")
OUT = os.path.join("data", "processed", "risk", "option_tail.json")
START, MIN_TRADES, K_MAX = "2018-01-01", 30, 3.0
SMILE = ["sm_slope", "sm_curv", "sm_term"]


def smile(path: str) -> dict:
    return smile_from_trades(pd.Timestamp(os.path.basename(path)[:10]), pd.read_parquet(path))


def smile_from_trades(day: pd.Timestamp, t: pd.DataFrame) -> dict:
    from src.market.deribit_iv_history import parse_instruments
    out = {"date": day}
    if t.empty:
        return out
    t = parse_instruments(t)
    t = t[t["days"].between(0.5, 10) & t["iv"].between(5, 400)]
    if len(t) < MIN_TRADES:
        return out
    level = np.median(t["iv"]) / 100
    k = (t["log_m"] / (level * np.sqrt(t["days"] / 365))).to_numpy()
    keep = np.abs(k) <= 2 * K_MAX
    t, k = t[keep], k[keep]
    e = pd.get_dummies(t["expiry"]).astype(float)
    A = np.column_stack([e.to_numpy(), k, k ** 2])
    w = np.sqrt(np.minimum(t["amount"].to_numpy(), 10))
    y = np.log(t["iv"].to_numpy() / 100)
    for _ in range(2):                                          # drugi raz bez odstających transakcji
        beta = np.linalg.lstsq(A * w[:, None], y * w, rcond=None)[0]
        res = np.abs(y - A @ beta)
        w = w * (res <= 4 * np.median(res) + 1e-9)
    b, c = beta[-2:]
    days = t.groupby("expiry")["days"].mean().reindex(e.columns)
    cnt = t.groupby("expiry").size().reindex(e.columns)
    near = days.between(0.9, 4)
    if not near.any():
        near = days == days[days >= 0.9].min() if (days >= 0.9).any() else days == days.max()
    a = float(np.average(beta[:-2][near.to_numpy()], weights=cnt[near]))
    lo, hi = max(np.quantile(k, 0.01), -K_MAX), min(np.quantile(k, 0.99), K_MAX)
    out.update(sm_level=a, sm_slope=b, sm_curv=c, sm_n=len(t), sm_kmin=lo)
    T = 1 / 365
    x = np.linspace(-10, 10, 4001) * level * np.sqrt(T)            # log(K/S) w skali jednego dnia
    kk = np.clip(x / (level * np.sqrt(T)), lo, hi)
    s = np.exp(np.clip(a + b * kk + c * kk ** 2, a - 0.7, a + 1.2))
    d2 = (-x - s ** 2 * T / 2) / (s * np.sqrt(T))
    F = np.clip(norm.cdf(-d2) + norm.pdf(d2) * np.sqrt(T) * np.gradient(s, x), 0, 1)
    F = np.maximum.accumulate(F)
    dF, mid = np.diff(F), (x[1:] + x[:-1]) / 2
    for lv in LEVELS:
        i = int(np.searchsorted(F, lv))
        if i == 0 or i >= len(x) - 1:
            continue
        out[f"VaR{lv:g}"] = 100 * x[i]
        out[f"ES{lv:g}"] = 100 * float((mid[:i] * dF[:i]).sum() / dF[:i].sum())
    return out


def step(X, base, tails, y1, rn, O, R, Rn) -> list[pd.DataFrame]:
    from src.forecast.models import OLS
    from src.risk.var_es import _rows, _tail_quantiles
    idx = X.index
    train = np.asarray(idx <= R - pd.Timedelta(days=2))
    seg = np.asarray((idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2)))
    ok = train & y1.notna().to_numpy()
    s = np.sqrt(OLS(base).fit(X[ok], y1[ok].to_numpy()).predict_var(X))
    z = rn.to_numpy() / s
    keep = train & np.isfinite(z)
    ratio = {lv: z[keep][z[keep] <= np.quantile(z[keep], lv)].mean() / np.quantile(z[keep], lv) for lv in LEVELS}
    out, dates, r = [], idx[seg] + pd.Timedelta(days=1), rn[seg].to_numpy()
    for name, cols in tails.items():
        F = ((X[cols] - X.loc[train, cols].mean()) / X.loc[train, cols].std()).fillna(0).to_numpy()
        Q, E = _tail_quantiles(F[keep], z[keep], F[seg], ratio)
        out.append(_rows(dates, name, r, s[seg], {lv: s[seg] * Q[lv] for lv in LEVELS}, {lv: s[seg] * E[lv] for lv in LEVELS}))
    V, E = {}, {}
    for lv in LEVELS:
        q = -O[f"VaR{lv:g}"].to_numpy()
        u = rn.to_numpy() / q
        u = u[train & np.isfinite(u)]
        c = np.quantile(u, lv)
        V[lv], E[lv] = q[seg] * c, q[seg] * u[u <= c].mean()
    out.append(_rows(dates, "opcje skalibrowane", r, s[seg], V, E))
    return out


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    from src.risk.var_es import CORE
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--rebuild", action="store_true")
    a = ap.parse_args()
    t0 = time.time()
    if a.rebuild or not os.path.exists(DENS):
        files = [f for f in sorted(glob.glob(os.path.join(TRADES, "*.parquet"))) if os.path.basename(f)[:10] >= START]
        pd.DataFrame(Parallel(n_jobs=a.jobs, batch_size=40)(delayed(smile)(f) for f in files)).to_parquet(DENS, index=False)
    O = pd.read_parquet(DENS).set_index("date").sort_index()
    print(f"Gęstości: {len(O)} dni, {time.time() - t0:.0f} s; braki wg roku:", O["VaR0.01"].isna().groupby(O.index.year).mean().round(2).to_dict())
    print(O[["sm_level", "sm_slope", "sm_curv", "sm_kmin", "VaR0.01", "VaR0.05", "ES0.01"]].describe().loc[["min", "25%", "50%", "75%", "max"]].round(3).to_string())
    X, groups, y1, rn, refits, ends = _data()
    O = O.reindex(X.index).ffill(limit=3)
    X = X.copy()
    X["sm_slope"], X["sm_curv"], X["sm_term"] = O["sm_slope"], O["sm_curv"], np.log(100 * np.exp(O["sm_level"])) - X["iv_dvol"]
    print("Korelacje kształtu uśmiechu z nastrojami:"); print(X[SMILE + list(CORE)].corr().loc[SMILE, list(CORE)].round(2).to_string())
    tails = {"ogon: opcje": SMILE, "ogon: nastroje": list(CORE), "ogon: opcje + nastroje": SMILE + list(CORE)}
    parts = Parallel(n_jobs=a.jobs)(delayed(step)(X, groups["har"] + groups["rynek"], tails, y1, rn, O, R, Rn) for R, Rn in zip(refits, ends))
    D = pd.concat([f for p in parts for f in p], ignore_index=True)
    raw = O[[f"{m}{lv:g}" for m in ("VaR", "ES") for lv in LEVELS]].copy()
    raw["r"], raw["sigma"], raw["model"] = rn, np.nan, "opcje surowe"
    raw.index = raw.index + pd.Timedelta(days=1)
    raw = raw[raw.index >= D["date"].min()].rename_axis("date").reset_index()
    old = pd.read_parquet(VAR_ES)
    D = pd.concat([D, raw, old[old["model"].isin([REF, TAIL, "GARCH-t"])]], ignore_index=True).dropna(subset=["r", "VaR0.01"])
    keys = [f"{m}{lv:g}" for m in ("VaR", "ES") for lv in LEVELS]
    W = {m: D[D["model"] == m].set_index("date") for m in ("opcje skalibrowane", TAIL, REF)}
    for name, m in (("średnia: opcje + H8", TAIL), ("średnia: opcje + HAR + rynek", REF)):
        c = ((W["opcje skalibrowane"][keys] + W[m][keys]) / 2).dropna()
        D = pd.concat([D, c.assign(model=name, sigma=np.nan, r=W[m]["r"].reindex(c.index)).rename_axis("date").reset_index()], ignore_index=True)
    L = _losses(D)
    names = list(L[0.01].columns)
    L = {lv: x[names].dropna() for lv, x in L.items()}
    pairs = [("główny", "ogon: opcje + nastroje", "ogon: opcje"), ("", TAIL, "opcje skalibrowane"), ("", "opcje skalibrowane", REF), ("", "ogon: opcje", REF),
             ("", "ogon: nastroje", REF), ("", TAIL, "ogon: opcje"), ("", "ogon: opcje + nastroje", REF), ("", "opcje skalibrowane", "GARCH-t"), ("", "opcje surowe", REF),
             ("po fakcie", "średnia: opcje + H8", "średnia: opcje + HAR + rynek"), ("po fakcie", "średnia: opcje + H8", "opcje skalibrowane"), ("po fakcie", "średnia: opcje + H8", REF)]
    rows = []
    for per, when in PERIODS.items():
        for kind, m, b in pairs:
            j = sum(x[when(x.index)][[m, b]] / x[when(x.index)][b].mean() for x in L.values()) / len(LEVELS)
            t = diebold_mariano(j[m], j[b])
            rows.append({"okres": per, "test": kind, "model": m, "odniesienie": b, "n": len(j), "zmiana_pct": 100 * (j[m].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    cover = [{"model": m, "okres": per, "poziom": lv, "przekroczenia_pct": 100 * float((g["r"] <= g[f"VaR{lv:g}"])[when(pd.DatetimeIndex(g["date"]))].mean())}
             for m, g in D[D["model"].isin(["opcje surowe", "opcje skalibrowane"])].groupby("model") for per, when in PERIODS.items() for lv in LEVELS]
    json.dump({"tests": rows, "coverage": cover}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 220)
    R = pd.DataFrame(rows)
    R["wynik"] = [f"{z:+.2f} (p {p:.3f})" for z, p in zip(R["zmiana_pct"], R["p_jednostronne"])]
    print(R.pivot_table(index=["test", "model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).to_string())
    print(R.groupby("okres")["n"].first().to_dict())
    print(pd.DataFrame(cover).pivot_table(index=["model", "okres"], columns="poziom", values="przekroczenia_pct").round(2).to_string())
    print(f"Gotowe: {time.time() - t0:.0f} s -> {OUT}")


if __name__ == "__main__":
    main()
