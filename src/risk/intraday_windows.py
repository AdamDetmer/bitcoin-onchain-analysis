"""Kiedy w ciągu doby powstaje zysk H8? Okna 8-godzinne i przesunięte okna 24-godzinne (druga lista pomysłów, pkt 6).

H8 jest istotne tylko przy dobie kończącej się o północy UTC (src.risk.measure_checks --hours). Tam przesuwały się razem: świece, moment prognozy
i wiek danych o nastrojach. Tu wejścia są ZAWSZE te same (stan na północ UTC, jak w całej pracy), a zmienia się tylko prognozowany odcinek:
  A. trzy rozłączne okna: 0-8, 8-16 i 16-24 UTC następnego dnia (granice = rozliczenia funding rate na Binance);
  B. okna 24-godzinne zaczynające się 0, 4, 8, 12, 16 i 20 godzin po północy.
Cel uczenia skali: zmienność z 5-minutowych zwrotów w tym samym oknie. Procedura i modele jak w H8, uczenie co miesiąc od 01.2021; w B dzień,
którego okno wchodzi w miesiąc oceny, jest usuwany z nauki.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny (A): średnia znormalizowana strata z trzech okien, H8 vs HAR + rynek, po 11.01.2024, DM jednostronny, p < 0,05;
  - zysk "powstaje w konkretnej porze", gdy dokładnie jedno okno ma p < 0,05 po Holmie, a jego przewaga różni się od średniej pozostałych (p < 0,05);
  - pomocniczo (B): jeśli przy stałych wejściach przesunięte okna nadal mają co najmniej 2/3 zysku z północy, o słabszym wyniku przy innych
    godzinach doby decydują wejścia, a nie sam odcinek zwrotu.

Uruchomienie z katalogu głównego repo (CPU, ok. 1-2 min):
    python -m src.risk.intraday_windows [--jobs 9]
Wynik: data/processed/risk/intraday_windows.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.risk.anatomy import PERIODS, joint
from src.risk.long_eval import REF
from src.risk.placebo import SCALE, TAIL, _data, _losses

OUT = os.path.join("data", "processed", "risk", "intraday_windows.json")
A = {f"{a}–{b} UTC": (a, b - a) for a, b in ((0, 8), (8, 16), (16, 24))}
B = {f"24 h od {s}:00": (s, 24) for s in (0, 4, 8, 12, 16, 20)}


def window(start: int, length: int) -> pd.DataFrame:
    """Dla dnia informacji t: zwrot (%) i log wariancji (%^2) od `start` godzin po północy kończącej dzień t, przez `length` godzin."""
    k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]).set_index("ts")["close"].sort_index()
    k = k[~k.index.duplicated()].asfreq("5min")
    p = np.log(k)
    r, n = 100 * p.diff(), 12 * length
    rv = (r ** 2).rolling(n, min_periods=int(0.9 * n)).mean() * n                  # świeca oznaczona początkiem; ostatnia w oknie zaczyna się 5 min przed końcem
    d = pd.date_range(k.index.min().normalize(), k.index.max().normalize())
    end = d + pd.Timedelta(days=1, hours=start + length) - pd.Timedelta(minutes=5)
    beg = d + pd.Timedelta(days=1, hours=start) - pd.Timedelta(minutes=5)
    f = p.ffill(limit=6)
    return pd.DataFrame({"r": 100 * (f.reindex(end).to_numpy() - f.reindex(beg).to_numpy()), "y": np.log(rv.reindex(end).to_numpy())}, index=d).replace([np.inf, -np.inf], np.nan)


def one(start: int, length: int, data) -> dict:
    from src.forecast.models import OLS
    X, groups, _, _, refits, ends = data
    W = window(start, length).reindex(X.index)
    old = V._vol_specs, V.TAIL_MODELS
    V._vol_specs = lambda g: {REF: lambda: OLS(g["har"] + g["rynek"]), SCALE: lambda: OLS(g["har"] + g["rynek"] + V.CORE)}
    V.TAIL_MODELS, out = {SCALE: TAIL}, []
    try:
        for R, Rn in zip(refits, ends):
            y, rn = W["y"].copy(), W["r"].copy()
            if start + length > 24:                                                # okno dnia R-2 kończy się już w miesiącu oceny
                y[R - pd.Timedelta(days=2)] = rn[R - pd.Timedelta(days=2)] = np.nan
            out += V._vol_step(X, groups, y, rn, R, Rn)
    finally:
        V._vol_specs, V.TAIL_MODELS = old
    D = pd.concat(out).dropna(subset=["r"])
    ref = {lv: s[REF].dropna() for lv, s in _losses(D[D["model"] == REF]).items()}
    g = D[(D["model"] == TAIL) & (D["date"] >= "2024-01-11")]
    return {"J": {per: joint(D[D["model"] == TAIL], ref, w) for per, w in PERIODS.items()}, "sd": float(g["r"].std()), "przekroczenia_5pct": 100 * float((g["r"] <= g["VaR0.05"]).mean())}


def main() -> None:
    from scipy.stats import norm
    from src.regimes.evaluation import diebold_mariano
    from src.risk.new_measures import holm
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=9)
    a = ap.parse_args()
    data = _data()
    al = {**{("A", k): v for k, v in A.items()}, **{("B", k): v for k, v in B.items()}}
    R = dict(zip(al, Parallel(n_jobs=a.jobs)(delayed(one)(*v, data) for v in al.values())))

    def dm(d: pd.Series) -> tuple[float, float]:
        t = diebold_mariano(1 + d, pd.Series(1.0, index=d.index))
        return 100 * float(d.mean()), float(t["DM"])
    rows, diff = [], {}
    for per in PERIODS:
        for part in ("A", "B"):
            E = pd.DataFrame({k: r["J"][per][TAIL] - r["J"][per][REF] for (p, k), r in R.items() if p == part}).dropna()
            for k in list(E) + ["średnio"]:
                z, t = dm(E[k] if k in E else E.mean(axis=1))
                rows.append({"czesc": part, "okno": k, "okres": per, "test": "główny" if (part, k, per) == ("A", "średnio", "po ETF") else "", "n": len(E), "zmiana_pct": z, "t": t, "p_jednostronne": float(norm.cdf(t))})
            if per == "po ETF" and part == "A":
                for k in E:
                    z, t = dm(E[k] - E.drop(columns=k).mean(axis=1))
                    diff[k] = {"roznica_pkt": z, "p_dwustronne": float(2 * norm.sf(abs(t)))}
    T = pd.DataFrame(rows)
    m = (T["czesc"] == "A") & (T["okres"] == "po ETF") & (T["okno"] != "średnio")
    T.loc[m, "p_holm"] = holm(T.loc[m, "p_jednostronne"])
    pd.set_option("display.width", 200)
    print(T[T["okres"].isin(["po ETF", "2021–2026"])].round(3).fillna("").to_string(index=False)); print("okno minus pozostałe:", json.dumps(diff, ensure_ascii=False))
    print({k: (round(r["sd"], 2), round(r["przekroczenia_5pct"], 1)) for (_, k), r in R.items()})
    json.dump({"tests": T.to_dict("records"), "roznice": diff, "opis": {k: {"sd": r["sd"], "przekroczenia_5pct": r["przekroczenia_5pct"]} for (_, k), r in R.items()}}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
