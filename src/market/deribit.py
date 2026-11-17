"""Sentyment z rynku derywatów (Deribit, publiczne API, bez klucza):
- DVOL: implikowana zmienność BTC na 30 dni ("VIX bitcoina"), dziennie, od 2021-03,
- funding rate kontraktu BTC-PERPETUAL: dodatni = przewaga długich pozycji (optymizm).

Uruchomienie z katalogu głównego repo:
    python -m src.market.deribit
"""
import os
import time
from datetime import datetime, timezone

import pandas as pd
import requests

API = "https://www.deribit.com/api/v2/public"
OUT_DIR = os.path.join("data", "raw", "market")
DAY_MS = 86_400_000
PAUSE_S = 0.5


def _get(method: str, params: dict) -> dict:
    for attempt in range(1, 6):
        resp = requests.get(f"{API}/{method}", params=params, timeout=30)
        if resp.status_code == 429:
            time.sleep(10 * attempt)
            continue
        resp.raise_for_status()
        time.sleep(PAUSE_S)
        return resp.json()["result"]
    raise RuntimeError(f"Deribit: przekroczony limit zapytań dla {method}")


def _ms(day: str) -> int:
    return int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp() * 1000)


def fetch_dvol(start: str = "2021-03-01", end: str | None = None) -> pd.DataFrame:
    """Dzienne świece DVOL (open, high, low, close)."""
    end_ms = int(time.time() * 1000) if end is None else _ms(end)
    rows, cursor = [], _ms(start)
    while cursor < end_ms:
        chunk_end = min(cursor + 500 * DAY_MS, end_ms)
        res = _get("get_volatility_index_data", {
            "currency": "BTC", "resolution": "1D",
            "start_timestamp": cursor, "end_timestamp": chunk_end,
        })
        rows.extend(res["data"])
        cursor = chunk_end + 1
    df = pd.DataFrame(rows, columns=["ts", "dvol_open", "dvol_high", "dvol_low", "dvol_close"])
    df["date"] = pd.to_datetime(df["ts"], unit="ms").dt.normalize()
    return df.drop(columns="ts").drop_duplicates("date").sort_values("date").reset_index(drop=True)


def fetch_funding(start: str = "2019-01-01", end: str | None = None) -> pd.DataFrame:
    """Godzinowy funding BTC-PERPETUAL zagregowany do dni.

    funding_8h_mean: średnia stopa 8h w ciągu dnia,
    funding_daily: suma stóp 1h = koszt utrzymania długiej pozycji przez dzień.
    """
    end_ms = int(time.time() * 1000) if end is None else _ms(end)
    rows, cursor = [], _ms(start)
    while cursor < end_ms:
        chunk_end = min(cursor + 30 * DAY_MS, end_ms)   # API zwraca maks. ok. 744 punkty godzinowe
        rows.extend(_get("get_funding_rate_history", {
            "instrument_name": "BTC-PERPETUAL",
            "start_timestamp": cursor, "end_timestamp": chunk_end,
        }))
        cursor = chunk_end + 1
    df = pd.DataFrame(rows)
    if df.empty:
        raise RuntimeError("Deribit nie zwrócił historii fundingu.")
    df["date"] = pd.to_datetime(df["timestamp"], unit="ms").dt.normalize()
    daily = df.groupby("date").agg(
        funding_8h_mean=("interest_8h", "mean"),
        funding_daily=("interest_1h", "sum"),
        funding_obs=("interest_1h", "size"),
    ).reset_index()
    return daily


def main() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    for name, fn in [("deribit_dvol", fetch_dvol), ("deribit_funding", fetch_funding)]:
        df = fn()
        path = os.path.join(OUT_DIR, f"{name}.parquet")
        df.to_parquet(path, index=False)
        print(f"{name}: {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {path}")


if __name__ == "__main__":
    main()
