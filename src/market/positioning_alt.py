"""Pozycje największych traderów z innych rynków niż BTCUSDT - czy sygnał top_pos_ls się powtarza.

Powód: H4, H5 i część H8 opierają się na jednej mierze z jednego kontraktu (Binance BTCUSDT, src.market.binance_futures).
Te same pliki "metrics" istnieją dla:
- BTCUSD_PERP (COIN-M): kontrakt zabezpieczany bitcoinem; pliki od 07.2021, ale proporcje traderów dopiero od 30.06.2026,
- ETHUSDT (USDT-M): replikacja na drugiej kryptowalucie; pliki od 12.2021.
Format i przeliczenia te same co w binance_futures (średnia dzienna logarytmów proporcji).

Uruchomienie z katalogu głównego repo (ok. 1-3 minuty na symbol, tylko brakujące dni):
    python -m src.market.positioning_alt [--symbol BTCUSD_PERP | ETHUSDT]
Wynik: data/raw/market/positioning_<symbol>.parquet (dni bez pliku w archiwum mają tylko datę)
"""
from __future__ import annotations

import argparse
import os
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd

from src.market.binance_futures import METRIC_COLS, _get_zip_csv, _read_csv

ROOT = "https://data.binance.vision/data/futures"
SYMBOLS = {"BTCUSD_PERP": ("cm", "2021-07-01"), "ETHUSDT": ("um", "2021-12-01")}
NAMES = {"sum_toptrader_long_short_ratio": "top_pos_ls", "count_toptrader_long_short_ratio": "top_acc_ls",
         "count_long_short_ratio": "all_acc_ls", "sum_taker_long_short_vol_ratio": "taker_ls"}
THREADS = 6


def path(symbol: str) -> str:
    return os.path.join("data", "raw", "market", f"positioning_{symbol.lower()}.parquet")


def day_row(symbol: str, day: pd.Timestamp) -> dict:
    text = _get_zip_csv(f"{ROOT}/{SYMBOLS[symbol][0]}/daily/metrics/{symbol}/{symbol}-metrics-{day:%Y-%m-%d}.zip")
    row = {"date": day, "file": text is not None}
    if text is None:
        return row
    num = _read_csv(text, METRIC_COLS)[METRIC_COLS[2:]].apply(pd.to_numeric, errors="coerce")
    num = num.mask(num <= 0)
    oi = num["sum_open_interest"].dropna()
    row["oi"] = float(oi.iloc[-1]) if len(oi) else np.nan
    for c, n in NAMES.items():
        row[n] = float(np.exp(np.log(num[c]).mean())) if num[c].notna().any() else np.nan
        row[f"n_{n}"] = int(num[c].notna().sum())
    return row


def fetch(symbol: str) -> pd.DataFrame:
    p = path(symbol)
    old = pd.read_parquet(p) if os.path.exists(p) else pd.DataFrame({"date": pd.to_datetime([])})
    end = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    recent = end - pd.Timedelta(days=7)                       # świeży plik mógł się pojawić z opóźnieniem
    have = set(old.loc[old["date"] < recent, "date"])
    days = [d for d in pd.date_range(SYMBOLS[symbol][1], end, freq="D") if d not in have]
    with ThreadPoolExecutor(THREADS) as ex:
        new = pd.DataFrame(list(ex.map(lambda d: day_row(symbol, d), days)))
    df = pd.concat([old[old["date"].isin(have)], new], ignore_index=True).sort_values("date").reset_index(drop=True)
    df.to_parquet(p, index=False)
    ok = df[df["top_pos_ls"].notna()]
    print(f"{symbol}: {len(df)} dni, z plikiem {int(df['file'].sum())}, z top_pos_ls {len(ok)} "
          f"({ok['date'].min():%Y-%m-%d} - {ok['date'].max():%Y-%m-%d}) -> {p}")
    return df


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbol", choices=list(SYMBOLS))
    a = ap.parse_args()
    for s in ([a.symbol] if a.symbol else SYMBOLS):
        fetch(s)
