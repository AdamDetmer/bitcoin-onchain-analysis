"""Cztery tanie sygnały ostrzegawcze naraz (trzecia lista pomysłów, pkt 18, 19, 20 i 37).

  funding  - rozjazd kosztu dźwigni między giełdami: |funding na Binance minus funding na Deribit| (pkt 18, bez Hyperliquid: krótka historia);
  gornicy  - kłopoty górników: minus log(przychód z 30 dni / przychód z 60 dni), wyżej = przychody spadają (pkt 19);
  oplaty   - log opłat w sieci Bitcoina w BTC (pkt 20);
  cisza    - minus log liczby autorów na trzech subredditach, wyżej = ciszej (pkt 37).
Średnia 7 dni i z-score z poprzednich 365 dni, jak w indeksach. Dane blockchain.com i CoinMetrics (górnicy, opłaty) wchodzą z opóźnieniem jednego dnia.

USTALONE PRZED URUCHOMIENIEM (31.12.2026):
  - JEDEN test główny na cztery pomysły: H8 + wszystkie cztery sygnały (w skali i w ogonie) vs H8, łączna strata FZ0, po 11.01.2024, DM jednostronny.
    Cztery osobne testy zaostrzyłyby poprawkę dla całej pracy, a żaden z tych pomysłów nie ma silniejszego uzasadnienia niż pozostałe;
  - pomocniczo, bez wpływu na wniosek: H8 + każdy sygnał osobno, same sygnały bez nastrojów vs HAR + rynek, zmienność w kolejnych 7 dniach
    (regresja z kontrolami jak w notebooku 10).

    python -m src.risk.small_signals [--jobs 10]     (CPU, ok. 1 min)
Wynik: data/processed/risk/small_signals.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd

import src.risk.var_es as V
from src.divergence.index import build_index, rolling_z
from src.risk.premium_parts import compare

NAMES = {"funding": "rozjazd fundingu", "gornicy": "kłopoty górników", "oplaty": "opłaty w sieci", "cisza": "cisza na Reddicie"}
ALL, ALONE = "H8 + cztery sygnały", "cztery sygnały bez nastrojów"


def signals(panel: pd.DataFrame) -> pd.DataFrame:
    p = panel.set_index("date").sort_index()
    rev = p["miners_revenue_usd"]
    authors = p[["reddit_bitcoin_authors", "reddit_bitcoinmarkets_authors", "reddit_cryptocurrency_authors"]].sum(axis=1, min_count=3)
    M = pd.DataFrame({"funding": 1e4 * (p["binance_funding_8h"] - p["funding_8h_mean"]).abs(),
                      "gornicy": -np.log(rev.rolling(30, min_periods=25).mean() / rev.rolling(60, min_periods=50).mean()).shift(1),
                      "oplaty": np.log(p["fees_btc"].where(p["fees_btc"] > 0)).shift(1),
                      "cisza": -np.log(authors.where(authors > 0))})
    return pd.DataFrame({c: rolling_z(M[c].rolling(7, min_periods=3).mean()) for c in M})


def main() -> None:
    from src.textinfo.analysis import CTRL, frame, ols
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=10)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    Z, CORE, F = signals(panel), list(V.CORE), list(NAMES)
    A = build_index(panel).set_index("date").join(Z)
    kor = A.loc["2024-01-11":, CORE + F].corr().loc[F].round(2)
    od = {c: f"{Z[c].first_valid_index():%Y-%m-%d}" for c in F}
    S = {"H8": (A, CORE), ALL: (A, CORE + F)} | {f"H8 + {n}": (A, CORE + [c]) for c, n in NAMES.items()} | {ALONE: (A, F)}
    T, vs, _, _ = compare(S, a.jobs)
    vs = pd.DataFrame(vs)
    vs["p_jednostronne"] = np.where(vs["zmiana_pct"] < 0, vs["p_dwustronne"] / 2, 1 - vs["p_dwustronne"] / 2)
    vs = vs[vs["wariant"].str.startswith("H8")].drop(columns="p_dwustronne")
    vs["test"] = np.where(vs["wariant"] == ALL, "główny", "")
    D, reg = frame().join(Z), []
    for c, n in NAMES.items():
        f, k = ols(D, "rv_fwd7", [c] + CTRL, 7)
        reg.append({"sygnal": n, "beta": float(f.params[c]), "t": float(f.tvalues[c]), "p": float(f.pvalues[c]), "n": k})
    pd.set_option("display.width", 200)
    print(od); print(kor.to_string()); print(vs.round(3).to_string(index=False)); print(T.round(3).to_string(index=False)); print(pd.DataFrame(reg).round(3).to_string(index=False))
    json.dump({"tests": vs.to_dict("records"), "vs_ref": T.to_dict("records"), "zmiennosc_7d": reg, "korelacje": kor.to_dict(), "od": od},
              open(os.path.join("data", "processed", "risk", "small_signals.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
