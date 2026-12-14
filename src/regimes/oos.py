"""Ocena poza próbą modeli reżimów (H5, wstęp do H8): prognozy kroczące bez zaglądania w przyszłość.

Schemat (okno rozszerzające): w każdej dacie ponownej estymacji T model jest szacowany na danych od
02.2018 do T-1; z tymi parametrami filtr idzie dalej aż do następnej daty, a prognoza na dzień t
korzysta tylko z informacji do t-1. Zmienne sterujące przejściami są standaryzowane statystykami
z próby uczącej, zwroty - centrowane średnią z próby uczącej.

Dziennie (estymacja co kwartał):    GARCH-t, MS(2)-GARCH-t ze stałymi przejściami i trzy wersje TVTP:
                                    rozrzut, bieżąca zmienność (vol7: z dziennych zwrotów z 7 dni), zmienność + rozrzut.
Tygodniowo (estymacja co 4 tyg.):  MS(2) zmienności ze stałymi przejściami i te same trzy TVTP
                                    (zmienność = log zmienności z poprzedniego tygodnia).

Uruchomienie z katalogu głównego repo (równolegle po datach estymacji):
    python -m src.regimes.oos [--only daily|weekly] [--jobs 12]
Wynik: data/processed/regimes/oos_daily.parquet, oos_weekly.parquet, oos_coefs.csv
"""
import argparse
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.regimes.markov import MarkovSwitching, _expand, forecast
from src.regimes.run import OUT, START_H5, load, weekly_frame

warnings.filterwarnings("ignore")

OOS_START = pd.Timestamp("2021-01-01")
REFIT_DAILY = 91
REFIT_WEEKLY = 4

DAILY_MODELS = {     # nazwa: (k, zmienne przejść)
    "GARCH-t": (1, []),
    "MS(2) stałe": (2, []),
    "TVTP: rozrzut": (2, ["div_rozrzut"]),
    "TVTP: zmienność": (2, ["vol7"]),
    "TVTP: zmienność + rozrzut": (2, ["vol7", "div_rozrzut"]),
}
WEEKLY_MODELS = {
    "MS(2) stałe": [],
    "TVTP: rozrzut": ["div_rozrzut"],
    "TVTP: zmienność": ["lvol_lag"],
    "TVTP: zmienność + rozrzut": ["lvol_lag", "div_rozrzut"],
}


def _fit_all(models: dict, y: pd.Series, data: pd.DataFrame, kw: dict, n_starts: int) -> dict:
    """Szacuje wszystkie modele na jednej próbie uczącej; TVTP startują z modelu stałego (zagnieżdżenie)."""
    fits = {}
    for name, (k, zc) in models.items():
        spec = MarkovSwitching(k, n_z=len(zc), **kw)
        starts = []
        if zc and "MS(2) stałe" in fits:
            starts.append(_expand(spec, fits["MS(2) stałe"][1].x, 0, len(zc)))
        if len(zc) == 2:   # model z dwiema zmiennymi startuje też z modelu z samą zmiennością
            starts.append(_expand(spec, fits["TVTP: zmienność"][1].x, 1, 2))
        res = spec.fit(y, data[zc] if zc else None, n_starts=n_starts, hessian=False, starts=starts)
        fits[name] = (spec, res)
    return fits


def _daily_step(d: pd.DataFrame, T: pd.Timestamp, T_next: pd.Timestamp) -> tuple[list, list]:
    train = d[d.index < T]
    m = train["r"].mean()
    fits = _fit_all(DAILY_MODELS, train["r"] - m, train, dict(model="garch", dist="t", mean=False), n_starts=4)
    seg = d[d.index < T_next]
    out, coefs = [], []
    for name, (spec, res) in fits.items():
        zc = DAILY_MODELS[name][1]
        f = forecast(spec, res, seg["r"] - m, seg[zc] if zc else None).loc[T:]
        f["mean"] += m
        for c in [c for c in f if c.startswith("VaR")]:
            f[c] += m
        f["model"], f["refit"] = name, T
        out.append(f)
        coefs.append({"refit": T, "model": name, "loglik": res.loglik, "nobs": res.nobs,
                      **{f"x{i}": v for i, v in enumerate(res.x)}})
    return out, coefs


def _weekly_step(w: pd.DataFrame, T: pd.Timestamp, T_next: pd.Timestamp) -> tuple[list, list]:
    train = w[w.index < T]
    models = {k: (2, v) for k, v in WEEKLY_MODELS.items()}
    fits = _fit_all(models, train["lvol"], train, dict(model="const", order_by="mean"), n_starts=6)
    seg = w[w.index < T_next]
    out, coefs = [], []
    for name, (spec, res) in fits.items():
        zc = WEEKLY_MODELS[name]
        f = forecast(spec, res, seg["lvol"], seg[zc] if zc else None).loc[T:]
        f["model"], f["refit"] = name, T
        out.append(f)
        coefs.append({"refit": T, "model": name, "loglik": res.loglik, "nobs": res.nobs})
    return out, coefs


def _run(step, data: pd.DataFrame, refits: list, jobs: int, label: str):
    ends = refits[1:] + [data.index.max() + pd.Timedelta(days=1)]
    t0 = time.time()
    parts = Parallel(n_jobs=jobs, verbose=5)(delayed(step)(data, T, Tn) for T, Tn in zip(refits, ends))
    fc = pd.concat([f for o, _ in parts for f in o]).rename_axis("date").reset_index()
    co = pd.DataFrame([c for _, cs in parts for c in cs]).assign(czestotliwosc=label)
    print(f"[{label}] {len(refits)} estymacji, {time.time() - t0:.0f} s")
    return fc, co


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=["daily", "weekly"])
    ap.add_argument("--jobs", type=int, default=max(os.cpu_count() // 2, 1))
    a = ap.parse_args()
    panel, idx, ft, r = load()
    coefs = []
    if a.only in (None, "weekly"):
        w = weekly_frame(r, idx).loc[START_H5:].dropna()
        refits = list(w.index[w.index >= OOS_START][::REFIT_WEEKLY])
        fc, co = _run(_weekly_step, w, refits, a.jobs, "tygodniowe")
        fc = fc.merge(w[["lvol"]].rename_axis("date").reset_index(), on="date")
        fc.to_parquet(os.path.join(OUT, "oos_weekly.parquet"))
        coefs.append(co)
    if a.only in (None, "daily"):
        d = pd.concat([r.rename("r"), idx["div_rozrzut"], ft["vol7"], np.log(100 * panel.set_index("date")["rv"]).rename("lrv")],
                      axis=1).loc[START_H5:].dropna(subset=["r", "div_rozrzut", "vol7"])
        refits = list(pd.date_range(OOS_START, d.index.max(), freq=f"{REFIT_DAILY}D"))
        fc, co = _run(_daily_step, d.drop(columns="lrv"), refits, a.jobs, "dzienne")
        fc = fc.merge(d[["r", "lrv"]].rename_axis("date").reset_index(), on="date")
        fc.to_parquet(os.path.join(OUT, "oos_daily.parquet"))
        coefs.append(co)
    path = os.path.join(OUT, "oos_coefs.csv")
    if a.only and os.path.exists(path):      # dopisz do wyników drugiej częstotliwości
        old = pd.read_csv(path, parse_dates=["refit"])
        old = old[~old["czestotliwosc"].isin([c["czestotliwosc"].iloc[0] for c in coefs])]
        coefs.insert(0, old)
    pd.concat(coefs).to_csv(path, index=False)


if __name__ == "__main__":
    main()
