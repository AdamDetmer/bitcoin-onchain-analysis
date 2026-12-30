"""Premia Coinbase: o ile cena BTC na Coinbase (USD) różni się od Binance (USDT).

Coinbase to główna giełda dla amerykańskich instytucji i dużych graczy (tam
kupują też emitenci ETF-ów). Dodatnia premia = silniejszy popyt z USA niż
z reszty rynku. Liczymy ją godzinowo i uśredniamy do dni, żeby nie zależeć
od momentu zamknięcia świecy na każdej giełdzie.

Uwaga: porównujemy USD z USDT, więc premia zawiera też odchylenie kursu USDT
od dolara. Po starcie ETF-ów to odchylenie jest prawie całą premią: korelacja
dzienna premii z kursem USDT/USD (Coinbase) wynosi 0,99, a premia po przeliczeniu
na dolary waha się ok. 6 razy słabiej (src.risk.premium_parts, 24.12.2026). Nie
opisywać tej miary jako samego "popytu z USA".

Wymaga wcześniej: python -m src.market.price_hourly (Binance godzinowo).
Uruchomienie z katalogu głównego repo (ok. 10-15 min, wznawialne):
    python -m src.market.coinbase_premium
"""
import os
import time
from datetime import datetime, timezone

import pandas as pd
import requests

API = "https://api.exchange.coinbase.com/products/BTC-USD/candles"
CACHE_DIR = os.path.join("data", "raw", "market", "coinbase_cache")
BINANCE_HOURLY = os.path.join("data", "raw", "market", "btc_price_hourly.parquet")
OUT_HOURLY = os.path.join("data", "raw", "market", "coinbase_hourly.parquet")
OUT_DAILY = os.path.join("data", "raw", "market", "coinbase_premium_daily.parquet")
HOURS_PER_REQUEST = 300       # limit API Coinbase
PAUSE_S = 0.4


def _get(start: datetime, end: datetime) -> list:
    params = {"granularity": 3600, "start": start.isoformat(), "end": end.isoformat()}
    for attempt in range(1, 8):
        try:
            resp = requests.get(API, params=params, timeout=60)
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
            time.sleep(30 * attempt)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            time.sleep(5 * attempt)
            continue
        resp.raise_for_status()
        time.sleep(PAUSE_S)
        return resp.json()
    raise RuntimeError("Coinbase: przekroczony limit zapytań")


def fetch_month(month: pd.Period) -> pd.DataFrame:
    start = month.start_time.to_pydatetime().replace(tzinfo=timezone.utc)
    end = (month + 1).start_time.to_pydatetime().replace(tzinfo=timezone.utc)
    # bieżący miesiąc: tylko do pełnej ostatniej godziny (API odrzuca zakresy z przyszłości)
    end = min(end, datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0))
    rows, cur = [], start
    while cur < end:
        nxt = min(cur + pd.Timedelta(hours=HOURS_PER_REQUEST), end)
        rows.extend(_get(cur, nxt - pd.Timedelta(seconds=1)))
        cur = nxt
    df = pd.DataFrame(rows, columns=["time", "low", "high", "open", "close", "volume"])
    df["ts"] = pd.to_datetime(df["time"], unit="s")
    return df[["ts", "close", "volume"]].drop_duplicates("ts").sort_values("ts")


def fetch_coinbase(start: str = "2017-08", end: str | None = None) -> pd.DataFrame:
    os.makedirs(CACHE_DIR, exist_ok=True)
    current = pd.Period(datetime.now(), freq="M")
    for month in pd.period_range(start, end or f"{datetime.now():%Y-%m}", freq="M"):
        path = os.path.join(CACHE_DIR, f"{month}.parquet")
        # miesiąc pobrany w trakcie (bez ostatnich godzin) trzeba dokończyć, gdy się zamknie; starsze zostają
        if os.path.exists(path) and month < current and (month < current - 1 or pd.read_parquet(path, columns=["ts"])["ts"].max() >= month.end_time.floor("h")):
            continue
        df = fetch_month(month)
        df.to_parquet(path, index=False)
        print(f"Coinbase {month}: {len(df)} godzin")
    files = sorted(os.listdir(CACHE_DIR))
    return pd.concat((pd.read_parquet(os.path.join(CACHE_DIR, f)) for f in files), ignore_index=True)


def premium_daily(coinbase: pd.DataFrame) -> pd.DataFrame:
    if not os.path.exists(BINANCE_HOURLY):
        raise FileNotFoundError(f"Brak {BINANCE_HOURLY} - uruchom najpierw: python -m src.market.price_hourly")
    binance = pd.read_parquet(BINANCE_HOURLY)[["ts", "close"]]
    h = coinbase.merge(binance, on="ts", suffixes=("_cb", "_bn"))
    h["premium_pct"] = 100 * (h["close_cb"] / h["close_bn"] - 1)
    h["date"] = h["ts"].dt.normalize()
    daily = h.groupby("date").agg(
        coinbase_premium_pct=("premium_pct", "mean"),
        coinbase_premium_hours=("premium_pct", "size"),
        coinbase_volume_btc=("volume", "sum"),
    ).reset_index()
    return daily[daily["coinbase_premium_hours"] >= 20]


def main() -> None:
    cb = fetch_coinbase()
    cb.to_parquet(OUT_HOURLY, index=False)
    daily = premium_daily(cb)
    daily.to_parquet(OUT_DAILY, index=False)
    print(f"Premia Coinbase: {len(daily)} dni ({daily['date'].min():%Y-%m-%d} - "
          f"{daily['date'].max():%Y-%m-%d}), mediana {daily['coinbase_premium_pct'].median():+.3f}% -> {OUT_DAILY}")


if __name__ == "__main__":
    main()
