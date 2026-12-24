"""H8 - która część rynku opcji niesie informację o ogonie (pomysł IV-7).

W indeksie instytucji są tylko skośność 25 delta i put/call. Z transakcji Deribit liczymy trzy brakujące miary:
  premia za zmienność  - log(DVOL^2 / zrealizowana wariancja z ostatnich 30 dni), w skali roku (Bollerslev, Tauchen i Zhou, 2009),
  struktura terminowa  - log(IV ATM 60-200 dni) - log(IV ATM 14-60 dni); poniżej zera = rynek boi się najbliższych tygodni,
  butterfly            - (IV put 25d + IV call 25d) / 2 / IV ATM - 1, terminy 14-60 dni; im wyższy, tym grubsze oba ogony.
Każda miara jak w indeksach: średnia 7 dni i z-score z poprzednich 365 dni. Ogon modelu HAR + rynek zależy od wybranych miar (ta sama
regresja kwantylowa co w H8), skala HAR + rynek bez zmian.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: ogon "skośność, put/call + trzy nowe" vs ogon "skośność, put/call", łączna strata FZ0, po 11.01.2024, DM jednostronny,
    p < 0,05 = "w opcjach jest więcej, niż bierze H8";
  - pomocniczo: każda z pięciu miar osobno vs HAR + rynek, z poprawką Holma na 5 testów; CDD + dwie stare miary vs CDD + pięć miar;
  - definicji i terminów nie zmieniamy po wyniku; model z prerejestracji bez zmian.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.risk.option_parts [--jobs 6] [--rebuild]
Wynik: data/processed/risk/option_parts.parquet, option_parts.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.stats import norm

import src.risk.option_tail as T
from src.risk.anatomy import PERIODS
from src.risk.long_eval import LEVELS, REF, VAR_ES
from src.risk.placebo import _data, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
CACHE = os.path.join(OUT, "option_parts.parquet")
NEAR, FAR, MIN = (14, 60), (60, 200), 5
OLD, NEW = ["z_skew_25d", "z_pc_ratio_log"], ["o_vrp", "o_term", "o_bfly"]
NAMES = {"z_skew_25d": "skośność", "z_pc_ratio_log": "put/call", "o_vrp": "premia za zmienność", "o_term": "struktura terminowa", "o_bfly": "butterfly"}


def day(path: str) -> dict:
    from src.market.deribit_iv_history import parse_instruments
    out, t = {"date": pd.Timestamp(os.path.basename(path)[:10])}, pd.read_parquet(path)
    if t.empty:
        return out
    t = parse_instruments(t)
    t = t[t["days"].between(NEAR[0], FAR[1]) & t["iv"].between(5, 400)]
    s, tau = t["iv"] / 100, t["days"] / 365
    d1 = (-t["log_m"] + 0.5 * s ** 2 * tau) / (s * np.sqrt(tau))
    call = norm.cdf(d1)                                                   # delta opcji call o tej samej cenie wykonania
    iv = lambda m: float(np.average(t["iv"][m], weights=t["amount"][m])) if m.sum() >= MIN else np.nan
    near, far, atm = t["days"] <= NEAR[1], t["days"] > FAR[0], (call >= 0.4) & (call <= 0.6)
    p25, c25 = (t["type"] == "P") & (call >= 0.65) & (call <= 0.85), (t["type"] == "C") & (call >= 0.15) & (call <= 0.35)
    return out | {"atm_near": iv(near & atm), "atm_far": iv(far & atm), "put25": iv(near & p25), "call25": iv(near & c25)}


def measures(panel: pd.DataFrame) -> pd.DataFrame:
    from src.divergence.index import rolling_z
    d = pd.read_parquet(CACHE).set_index("date").sort_index().reindex(panel.index)
    raw = pd.DataFrame({"o_vrp": np.log(panel["dvol_combined"] ** 2 / (365 * 1e4 * (panel["rv"] ** 2).rolling(30, min_periods=24).mean())),
                        "o_term": np.log(d["atm_far"] / d["atm_near"]), "o_bfly": (d["put25"] + d["call25"]) / 2 / d["atm_near"] - 1})
    return raw, pd.DataFrame({c: rolling_z(raw[c].rolling(7, min_periods=3).mean()) for c in raw})


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--rebuild", action="store_true")
    a = ap.parse_args()
    if a.rebuild or not os.path.exists(CACHE):
        files = [f for f in sorted(glob.glob(os.path.join(T.TRADES, "*.parquet"))) if os.path.basename(f)[:10] >= T.START]
        pd.DataFrame(Parallel(n_jobs=a.jobs, batch_size=40)(delayed(day)(f) for f in files)).to_parquet(CACHE, index=False)
    from src.divergence.index import layer_components
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    raw, Z = measures(panel.set_index("date"))
    print("opis miar po ETF:\n", raw.loc["2024-01-11":].describe().round(3).to_string()); print("braki wg roku:\n", raw.isna().groupby(raw.index.year).mean().round(2).loc[2018:].to_string())
    X, groups, y1, rn, refits, ends = _data()
    X = X.copy()
    C = {c: z for comp in layer_components(panel).values() for c, z in comp.items()}
    X["z_skew_25d"], X["z_pc_ratio_log"], X["z_cdd"] = (C[c].reindex(X.index) for c in ("skew_25d", "pc_ratio_log", "cdd"))
    X[NEW] = Z.reindex(X.index)
    print("korelacje z-score po ETF:\n", X.loc["2024-01-11":, OLD + NEW + ["z_cdd"]].corr().round(2).to_string())
    tails = {"stare": OLD, "stare + nowe": OLD + NEW, "nowe": NEW, "CDD + stare": ["z_cdd"] + OLD, "CDD + stare + nowe": ["z_cdd"] + OLD + NEW} | {NAMES[c]: [c] for c in OLD + NEW}
    O = pd.read_parquet(T.DENS).set_index("date").sort_index().reindex(X.index).ffill(limit=3)
    parts = Parallel(n_jobs=a.jobs)(delayed(T.step)(X, groups["har"] + groups["rynek"], tails, y1, rn, O, R, Rn) for R, Rn in zip(refits, ends))
    D = pd.concat([f for p in parts for f in p] + [pd.read_parquet(VAR_ES).query("model == @REF")], ignore_index=True).dropna(subset=["r", "VaR0.01"])
    D = D[D["model"] != "opcje skalibrowane"]
    L = {lv: x.dropna() for lv, x in _losses(D).items()}
    pairs = [("główny", "stare + nowe", "stare"), ("", "stare", REF), ("", "nowe", REF), ("", "stare + nowe", REF), ("", "CDD + stare", REF), ("", "CDD + stare + nowe", "CDD + stare")]
    pairs += [("osobno", NAMES[c], REF) for c in OLD + NEW]
    rows = []
    for per, when in PERIODS.items():
        for kind, m, b in pairs:
            j = sum(x[when(x.index)][[m, b]] / x[when(x.index)][b].mean() for x in L.values()) / len(LEVELS)
            t = diebold_mariano(j[m], j[b])
            rows.append({"okres": per, "test": kind, "model": m, "odniesienie": b, "n": len(j), "zmiana_pct": 100 * (j[m].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    R = pd.DataFrame(rows)
    for per, g in R[R["test"] == "osobno"].groupby("okres"):
        p = g["p_jednostronne"].sort_values()
        R.loc[p.index, "p_holm"] = np.minimum(1, np.maximum.accumulate(p.to_numpy() * np.arange(len(p), 0, -1)))
    pd.set_option("display.width", 220)
    print(R[R["okres"].isin(["po ETF", "2021–2026"])].round(3).to_string(index=False))
    json.dump({"tests": R.to_dict("records")}, open(os.path.join(OUT, "option_parts.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
