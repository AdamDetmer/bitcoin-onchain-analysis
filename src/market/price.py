"""Dzienna cena BTC-USD z Yahoo Finance, pełna historia (od 2014-09).

Doba UTC. Tuż po północy UTC Yahoo nie ma jeszcze świecy za wczoraj, za to ma niepełną świecę
z dzisiaj (sprawdzone 22.12.2026 o 01:20 UTC: po 20.12 od razu 22.12). Dlatego:
- niepełna doba bieżąca jest odrzucana (panel ma tylko zamknięte dni),
- brakujące zamknięte dni na końcu są uzupełniane dzienną świecą BTCUSDT z publicznego API Binance
  (OHLC; wolumen pusty, bo Yahoo podaje wolumen zbiorczy z wielu giełd - inna skala).
Przy następnym pobraniu Yahoo zwykle ma już ten dzień i wiersz z Binance zostaje zastąpiony.

Uruchomienie z katalogu głównego repo:
    python -m src.market.price
"""
import os

import numpy as np
import pandas as pd
import requests
import yfinance as yf

OUT_PATH = os.path.join("data", "raw", "market", "btc_price_daily.parquet")
BINANCE_START = pd.Timestamp("2017-08-18")     # pierwsza pełna doba BTCUSDT na Binance
REST_HOSTS = ("https://data-api.binance.vision", "https://api.binance.com", "https://api1.binance.com")


def fetch_price(ticker: str = "BTC-USD") -> pd.DataFrame:
    df = yf.Ticker(ticker).history(period="max", auto_adjust=False).reset_index()
    df["date"] = pd.to_datetime(df["Date"]).dt.tz_localize(None).dt.normalize()
    df = df.rename(columns={"Open": "open", "High": "high", "Low": "low",
                            "Close": "price", "Volume": "total_volume"})
    return df[["date", "open", "high", "low", "price", "total_volume"]].sort_values("date").reset_index(drop=True)


def _binance_daily(start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    """Dzienne świece BTCUSDT (doba UTC) od start do end włącznie."""
    params = {"symbol": "BTCUSDT", "interval": "1d", "limit": 1000,
              "startTime": int(start.timestamp() * 1000),
              "endTime": int((end + pd.Timedelta(days=1)).timestamp() * 1000) - 1}
    last_err = None
    for host in REST_HOSTS:
        try:
            r = requests.get(f"{host}/api/v3/klines", params=params, timeout=30)
            if r.status_code != 200:
                last_err = f"{host}: HTTP {r.status_code}"
                continue
            rows = [{"date": pd.to_datetime(int(k[0]), unit="ms"), "open": float(k[1]), "high": float(k[2]),
                     "low": float(k[3]), "price": float(k[4]), "total_volume": float("nan")} for k in r.json()]
            return pd.DataFrame(rows, columns=["date", "open", "high", "low", "price", "total_volume"])
        except requests.RequestException as exc:
            last_err = f"{host}: {type(exc).__name__}"
    raise RuntimeError(f"Binance 1d niedostępne ({last_err})")


def complete_days(df: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    """Tylko zamknięte doby UTC; brakujące dni (na końcu i w środku szeregu) z Binance.

    Dziura w środku jest groźniejsza niż brak na końcu: bez wiersza dnia D zwrot z D+1 obejmuje dwie doby.
    Yahoo potrafi ją zostawić na stałe (np. 20.12.2026)."""
    today = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    df = df[df["date"] < today]
    yesterday = today - pd.Timedelta(days=1)
    start = max(df["date"].min(), BINANCE_START)
    missing = pd.date_range(start, yesterday, freq="D").difference(pd.DatetimeIndex(df["date"]))
    filled: list[str] = []
    if len(missing):
        # osobno każdy ciągły blok: jedno zapytanie od pierwszej do ostatniej dziury przekroczyłoby limit 1000 świec
        block = (pd.Series(missing).diff() != pd.Timedelta(days=1)).cumsum().to_numpy()
        b = pd.concat([_binance_daily(g[0], g[-1]) for g in (missing[block == k] for k in np.unique(block))])
        b = b[b["date"].isin(missing)]
        if len(b):
            df = pd.concat([df, b]).sort_values("date").reset_index(drop=True)
            filled = [f"{d:%Y-%m-%d}" for d in b["date"]]
    return df, filled


def main() -> None:
    df = fetch_price()
    try:
        df, filled = complete_days(df)
    except Exception as exc:          # bez Binance zostaje Yahoo bez niepełnej doby
        today = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
        df, filled = df[df["date"] < today], []
        print(f"Uzupełnienie z Binance nie powiodło się: {type(exc).__name__}: {exc}")
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}"
          + (f"; z Binance: {', '.join(filled)}" if filled else ""))


if __name__ == "__main__":
    main()
