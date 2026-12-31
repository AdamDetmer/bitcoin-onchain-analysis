"""Czy nastroje w prognozie ryzyka Bitcoina mają znaczenie dla zwykłego portfela (trzecia lista pomysłów, pkt 24). Opis praktyczny, nie test.

Portfel: akcje S&P 500 i obligacje USA w proporcji 60:35, a do tego udział w Bitcoina kosztem obu. Liczymy dzienny VaR i ES (2,5%) całego portfela
dwa razy: z prognozą ryzyka BTC z modelu "HAR + rynek" i z H8. Reszta jest identyczna, więc różnica pochodzi tylko z nastrojów i niezgody.

USTALONE PRZED URUCHOMIENIEM (31.12.2026):
  - udział BTC: 1, 5, 10, 20, 50 i 100%; główny przypadek to 5%; okres po 11.01.2024, dodatkowo 2021 - 10.01.2024;
  - filtrowana symulacja historyczna: 500 wspólnych sesji sprzed prognozy, zwroty akcji i obligacji przeskalowane do bieżącej zmienności EWMA (0,94),
    zwroty BTC przeskalowane tak, by ich kwantyl 2,5% równał się prognozie VaR modelu. Zależność między rynkami bierze się ze wspólnych dni;
  - obligacje: przybliżenie z rentowności 10-letniej (duration 8,5), bo nie mamy ceny funduszu;
  - tylko dni sesji w USA, więc ryzyko weekendów BTC jest pominięte;
  - miary: o ile procent różni się VaR portfela (mediana i 95. percentyl), dni z przekroczeniem, zmiana straty FZ0. Bez wartości p, bez rejestru.

Uruchomienie z katalogu głównego repo (CPU, kilka sekund):
    python -m src.risk.portfolio_weight
Wynik: data/processed/risk/portfolio_weight.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

A, WINDOW, DURATION, ETF = 0.025, 500, 8.5, "2024-01-11"
WEIGHTS = (0.01, 0.05, 0.10, 0.20, 0.50, 1.0)
BASE, H8 = "HAR + rynek", "HAR + rynek + warstwy, ogon zależny od niezgody"
OUT = os.path.join("data", "processed", "risk", "portfolio_weight.json")


def fz0(y: np.ndarray, v: np.ndarray, e: np.ndarray) -> np.ndarray:
    return -1.0 * (y <= v) * (v - y) / (A * e) + v / e + np.log(-e) - 1


def ewma_vol(r: pd.Series) -> pd.Series:
    """Zmienność znana przed danym dniem."""
    return np.sqrt((r ** 2).ewm(alpha=0.06, min_periods=60).mean()).shift(1)


def tail(s: np.ndarray) -> tuple[float, float]:
    v = float(np.quantile(s, A))
    return v, float(s[s <= v].mean())


def main() -> None:
    m = pd.read_parquet("data/raw/market/macro_daily.parquet").set_index("date").query("us_session == 1")
    btc = np.log(pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")["price"]).diff()
    R = pd.DataFrame({"akcje": 100 * m["sp500_ret"], "obligacje": -DURATION * m["us10y"].diff() + m["us10y"].shift(1) / 252, "btc": 100 * btc}).dropna()
    vol = R[["akcje", "obligacje"]].apply(ewma_vol)
    Z = (R[["akcje", "obligacje"]] / vol)
    V = pd.read_parquet("data/processed/risk/var_es.parquet").pivot(index="date", columns="model", values=f"VaR{A:g}")
    rows = []
    for d in R.index[R.index.isin(V.index)]:
        i = R.index.get_loc(d)
        z, b = Z.iloc[i - WINDOW:i].to_numpy(), R["btc"].iloc[i - WINDOW:i].to_numpy()
        trad = z * vol.iloc[i].to_numpy()
        y = R.iloc[i]
        for model in (BASE, H8):
            sb = b * V.at[d, model] / np.quantile(b, A)
            for w in WEIGHTS:
                wa, wo = (1 - w) * 60 / 95, (1 - w) * 35 / 95
                v, e = tail(wa * trad[:, 0] + wo * trad[:, 1] + w * sb)
                rows.append((d, model, w, v, e, wa * y["akcje"] + wo * y["obligacje"] + w * y["btc"]))
    T = pd.DataFrame(rows, columns=["date", "model", "udzial", "VaR", "ES", "r"])
    T["fz0"], T["trafienie"] = fz0(T["r"].to_numpy(), T["VaR"].to_numpy(), T["ES"].to_numpy()), T["r"] <= T["VaR"]
    out = []
    for name, S in (("po ETF", T[T["date"] >= ETF]), ("2021 – przed ETF", T[(T["date"] >= "2021-01-01") & (T["date"] < ETF)])):
        for w, g in S.groupby("udzial"):
            p = g.pivot(index="date", columns="model")
            diff = 100 * (p["VaR"][H8] / p["VaR"][BASE] - 1)
            out.append({"okres": name, "udzial_btc": w, "sesje": len(p), "VaR_baza_mediana": float(p["VaR"][BASE].median()), "roznica_VaR_mediana_proc": float(diff.abs().median()), "roznica_VaR_95_proc": float(diff.abs().quantile(.95)),
                        "przekroczenia_baza_proc": float(100 * p["trafienie"][BASE].mean()), "przekroczenia_h8_proc": float(100 * p["trafienie"][H8].mean()),
                        "zmiana_fz0_proc": float(100 * (p["fz0"][H8].mean() - p["fz0"][BASE].mean()) / abs(p["fz0"][BASE].mean())), "zmiana_fz0": float(p["fz0"][H8].mean() - p["fz0"][BASE].mean())})
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump({"wyniki": out}, f, ensure_ascii=False, indent=1)
    pd.set_option("display.width", 250, "display.max_columns", 20)
    print(pd.DataFrame(out).round(3).to_string(index=False))


if __name__ == "__main__":
    main()
