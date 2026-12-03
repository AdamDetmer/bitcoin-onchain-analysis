"""Podaż stablecoinów z DefiLlama (od 11.2017): "gotówka" czekająca na wejście na rynek krypto.

Rosnąca podaż USDT/USDC = nowy kapitał wpływa do ekosystemu (potencjalny popyt
na BTC), spadająca = kapitał wychodzi. Pobieramy łączną podaż wszystkich
stablecoinów oraz osobno USDT i USDC; liczymy też zmiany 7- i 30-dniowe.

Uruchomienie z katalogu głównego repo:
    python -m src.market.stablecoins
"""
import os

import numpy as np
import pandas as pd
import requests

BASE = "https://stablecoins.llama.fi"
OUT_PATH = os.path.join("data", "raw", "market", "stablecoins_daily.parquet")
COINS = {"1": "usdt", "2": "usdc"}


def _series(points: list, key: str) -> pd.Series:
    rows = [(int(p["date"]), p[key].get("peggedUSD")) for p in points if p.get(key)]
    s = pd.Series({pd.to_datetime(t, unit="s").normalize(): v for t, v in rows}, dtype=float)
    return s.sort_index()


def fetch_stablecoins() -> pd.DataFrame:
    total = requests.get(f"{BASE}/stablecoincharts/all", timeout=120)
    total.raise_for_status()
    frames = {"stable_total_usd": _series(total.json(), "totalCirculatingUSD")}
    for coin_id, name in COINS.items():
        resp = requests.get(f"{BASE}/stablecoin/{coin_id}", timeout=120)
        resp.raise_for_status()
        frames[f"stable_{name}_usd"] = _series(resp.json()["tokens"], "circulating")
    df = pd.DataFrame(frames)
    df.index.name = "date"
    df = df.sort_index()
    df["stable_total_chg7_pct"] = 100 * df["stable_total_usd"].pct_change(7)
    df["stable_total_chg30_pct"] = 100 * df["stable_total_usd"].pct_change(30)
    df["stable_total_log"] = np.log(df["stable_total_usd"])
    return df.reset_index()


def main() -> None:
    df = fetch_stablecoins()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    last = df.dropna(subset=["stable_total_usd"]).iloc[-1]
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")
    print(f"Łączna podaż stablecoinów na {last['date']:%Y-%m-%d}: {last['stable_total_usd'] / 1e9:,.1f} mld USD")


if __name__ == "__main__":
    main()
