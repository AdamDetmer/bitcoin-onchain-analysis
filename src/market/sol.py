"""Dane dla Solany - do sprawdzenia H8 na trzeciej kryptowalucie (src.risk.sol_replication).

Te same funkcje co dla ETH (src.market.eth, inny symbol). Wszystko darmowe i bez klucza:
  klines, binance_funding   Binance SOLUSDT od 09.2020       positioning  long/short z plików "metrics" Binance
  margin    Bitfinex SOL/USD, godzinowe od 05.2021            coinbase     SOL-USD od 06.2021
  upbit     KRW-SOL (kimchi premium)                           cot          CFTC: SOL na CME (177741), raporty od 07.2025
  etf       spotowe ETF-y na SOL od 28.10.2025, DefiLlama
Brak: własnej zmienności implikowanej (Deribit nie liczy DVOL dla SOL - używamy DVOL Bitcoina), funding Deribit (kontrakt dopiero od
2022 r., pomijamy), przepływów na giełdy (Coin Metrics nie udostępnia), CDD, opcji, premii funduszu Grayscale.

    python -m src.market.sol
Wynik: data/raw/market/sol/<źródło>.parquet
"""
from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests

import src.market.eth as E

E.DIR, E.COIN, E.START = os.path.join("data", "raw", "market", "sol"), "SOL", "2020-09"


def positioning() -> pd.DataFrame:
    import src.market.positioning_alt as m
    m.SYMBOLS["SOLUSDT"] = ("um", "2021-12-01")
    return m.fetch("SOLUSDT")


def cot() -> pd.DataFrame:
    import src.market.cftc_cot as m
    m.CONTRACT = "177741"
    return m.to_daily(m.fetch_cot())[["date", "cot_assetmgr_net_pct"]]


def etf() -> pd.DataFrame:
    r = requests.get("https://etfs.llama.fi/flows", timeout=60)
    r.raise_for_status()
    d = pd.DataFrame([x for x in r.json() if x["gecko_id"] == "solana"])
    return pd.DataFrame({"date": pd.to_datetime(d["day"]).dt.tz_localize(None).dt.normalize(), "etf_flow_total_musd": d["total_flow_usd"].astype(float) / 1e6}).sort_values("date")


if __name__ == "__main__":
    os.makedirs(E.DIR, exist_ok=True)
    todo = [E.klines, E.binance_funding, E.margin, E.coinbase, E.upbit, cot, etf, positioning]
    with ThreadPoolExecutor(len(todo)) as ex:
        print("\n".join(["Podsumowanie:"] + list(ex.map(E.one, todo))))
