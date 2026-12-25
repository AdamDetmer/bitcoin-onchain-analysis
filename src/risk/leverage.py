"""Dźwignia rynku i ryzyko (pomysł 17 z drugiej listy): czy przelewarowanie rynku zapowiada stratę lepiej niż to, co już mamy.

  dzwignia   - log(otwarte pozycje BTCUSDT na Binance / BTC na giełdach według CoinMetrics); przybliżenie "estimated leverage ratio";
  oi_obrot   - log(otwarte pozycje w USD / dzienny obrót w USD według Yahoo): ile dni handlu trzeba, by zamknąć pozycje;
  koszt      - funding (w skali roku) minus stopa Fed, razy otwarte pozycje w stosunku do BTC na giełdach: ile lewary płacą za utrzymanie pozycji.
Średnia 7 dni i z-score z poprzednich 365 dni, jak w indeksach. Otwarte pozycje mamy od końca 2020 r., więc z-score zaczyna się w 2021 r.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - testy główne H8: H8 + miara vs H8, łączna strata FZ0, po 11.01.2024, DM jednostronny, korekta Holma na trzy miary;
  - test główny H5: dźwignia zmienia przejścia reżimów (test LR w dziennym MS(2)-GARCH-t, od początku miary), p < 0,05;
  - pomocniczo: HAR + rynek + sama miara vs HAR + rynek, wszystkie trzy naraz, zmienność w kolejnych 7 dniach (regresja z kontrolami jak w notebooku 10).

    python -m src.risk.leverage [--jobs 6]     (CPU, ok. 3 min)
Wynik: data/processed/risk/leverage.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd

import src.risk.var_es as V
from src.divergence.index import build_index, rolling_z
from src.risk.new_measures import holm
from src.risk.premium_parts import compare

NAMES = {"dzwignia": "dźwignia", "oi_obrot": "pozycje do obrotu", "koszt": "koszt dźwigni"}


def measures(panel: pd.DataFrame) -> pd.DataFrame:
    p = panel.set_index("date")
    lev = p["oi_btc"] / p["ex_supply_btc"].ffill(limit=3)
    carry = 3 * 365 * 100 * p["binance_funding_8h"].fillna(p["funding_8h_mean"]) - p["fed_funds"].ffill(limit=7)
    return pd.DataFrame({"dzwignia": np.log(lev), "oi_obrot": np.log(p["oi_usd"] / p["total_volume"]), "koszt": carry * lev}).replace([np.inf, -np.inf], np.nan)


def main() -> None:
    from src.regimes.markov import tvtp_test
    from src.textinfo.analysis import CTRL, frame, ols
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    M = measures(panel)
    print(M.describe().loc[["count", "min", "50%", "max"]].round(3).to_string(), "\nod:", {c: f"{M[c].first_valid_index():%Y-%m-%d}" for c in M})
    print("jednostki: funding", panel["binance_funding_8h"].median(), "stopa Fed", panel["fed_funds"].dropna().iloc[-1])
    Z = pd.DataFrame({c: rolling_z(M[c].rolling(7, min_periods=3).mean()) for c in NAMES})
    CORE, A = list(V.CORE), build_index(panel).set_index("date").join(Z)
    kor = A.loc["2024-01-11":, CORE + list(NAMES)].corr().loc[list(NAMES)].round(2)
    print(kor.to_string())
    S = {"H8": (A, CORE)} | {f"H8 + {n}": (A, CORE + [c]) for c, n in NAMES.items()} | {"H8 + wszystkie": (A, CORE + list(NAMES))} | {n: (A, [c]) for c, n in NAMES.items()}
    T, vs, _, _ = compare(S, a.jobs)
    vs = pd.DataFrame(vs)
    vs["p_jednostronne"] = np.where(vs["zmiana_pct"] < 0, vs["p_dwustronne"] / 2, 1 - vs["p_dwustronne"] / 2)
    m = vs["wariant"].isin([f"H8 + {n}" for n in NAMES.values()])
    vs.loc[m, "p_holm"] = holm(vs.loc[m, "p_jednostronne"])
    vs = vs[vs["wariant"].str.startswith("H8")].drop(columns="p_dwustronne")
    d = pd.concat([(100 * panel.set_index("date")["log_return"]).rename("r"), Z["dzwignia"]], axis=1).dropna()
    t = tvtp_test(d["r"] - d["r"].mean(), d["dzwignia"], model="garch", dist="t", mean=False)
    h5 = {"test": "główny H5", "LR": float(t["LR"]), "p": float(t["p"]), "n": len(d), "od": f"{d.index.min():%Y-%m-%d}"}
    D, reg = frame().join(Z), []
    for c, n in NAMES.items():
        f, k = ols(D, "rv_fwd7", [c] + CTRL, 7)
        reg.append({"miara": n, "beta": float(f.params[c]), "t": float(f.tvalues[c]), "p": float(f.pvalues[c]), "n": k})
    print(vs.round(3).to_string(index=False)); print(T[(T["okres"] == "po ETF") & T["wariant"].isin(NAMES.values())].round(3).to_string(index=False)); print(h5); print(pd.DataFrame(reg).round(3).to_string())
    json.dump({"tests": vs.to_dict("records"), "vs_ref": T.to_dict("records"), "h5": h5, "zmiennosc_7d": reg, "korelacje": kor.to_dict()}, open(os.path.join("data", "processed", "risk", "leverage.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
