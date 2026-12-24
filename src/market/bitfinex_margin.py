"""Pozycje lewarowane na Bitfinex (margin longs/shorts BTC/USD), od 2016-11.

Zamiennik fundingu dla lat przed 2019: BitMEX (jedyne źródło fundingu z
2016-2018) zakończył działalność we wrześniu 2026, a Deribit ma funding od 2019-04.
Rosnący udział longów = optymizm graczy z dźwignią, skoki shortów = zakłady na spadek.

API zwraca dane minutowe (maks. 10 000 punktów na zapytanie), więc pobieramy
je porcjami i od razu zapisujemy jedną wartość na dzień: stan na koniec dnia (UTC).
Cache co miesiąc, przerwane pobieranie wznawia się od brakującego miesiąca.

Uruchomienie z katalogu głównego repo (ok. 30-40 min):
    python -m src.market.bitfinex_margin
"""
import argparse
import os
import time
from datetime import date

import pandas as pd
import requests

URL = "https://api-pub.bitfinex.com/v2/stats1/pos.size:1m:tBTCUSD:{side}/hist"
CACHE_DIR = os.path.join("data", "raw", "market", "bitfinex_margin_cache")
OUT_PATH = os.path.join("data", "raw", "market", "bitfinex_margin_daily.parquet")
PAUSE_S = 2.0          # publiczne API Bitfinex: ok. 30 zapytań na minutę


def _get(params: dict, side: str) -> list:
    for attempt in range(1, 8):
        try:
            resp = requests.get(URL.format(side=side), params=params, timeout=60)
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as exc:   # np. chwilowy brak sieci
            print(f"  brak połączenia ({type(exc).__name__}), ponawiam za {60 * attempt}s")
            time.sleep(60 * attempt)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            time.sleep(30 * attempt)
            continue
        resp.raise_for_status()
        time.sleep(PAUSE_S)
        return resp.json()
    raise RuntimeError("Bitfinex: przekroczony limit zapytań")


def fetch_side_month(side: str, month: pd.Period) -> pd.Series:
    """Minutowe dane jednego miesiąca -> ostatnia wartość każdego dnia (BTC)."""
    start = int(month.start_time.timestamp() * 1000)
    end = int((month + 1).start_time.timestamp() * 1000) - 1
    # API odrzuca koniec zakresu w przyszłości ("time_interval: invalid") - dla bieżącego miesiąca do teraz
    end = min(end, int(pd.Timestamp.now(tz="UTC").timestamp() * 1000) - 60_000)
    points = []
    while start <= end:
        batch = _get({"start": start, "end": end, "limit": 10000, "sort": 1}, side)
        if not batch:
            break
        points.extend(batch)
        start = batch[-1][0] + 1
        if len(batch) < 10000:
            break
    if not points:
        return pd.Series(dtype=float)
    s = pd.DataFrame(points, columns=["ts", "size"]).drop_duplicates("ts")
    s["ts"] = pd.to_datetime(s["ts"], unit="ms")
    return s.set_index("ts")["size"].sort_index().groupby(lambda t: t.normalize()).last()


def fetch_margin(start: str, end: str) -> pd.DataFrame:
    os.makedirs(CACHE_DIR, exist_ok=True)
    current = pd.Period(pd.Timestamp.now(tz="UTC").tz_localize(None), freq="M")
    for month in pd.period_range(start, end, freq="M"):
        path = os.path.join(CACHE_DIR, f"{month}.parquet")
        # miesiąc zamknięty i kompletny w cache -> pomijamy; pobrany w trakcie miesiąca -> dociągamy
        if os.path.exists(path) and month < current and \
                pd.read_parquet(path, columns=["date"])["date"].max() >= month.end_time.normalize():
            continue
        t0 = time.time()
        longs, shorts = fetch_side_month("long", month), fetch_side_month("short", month)
        df = pd.DataFrame({"margin_longs_btc": longs, "margin_shorts_btc": shorts})
        df.index.name = "date"
        df.reset_index().to_parquet(path, index=False)
        print(f"Bitfinex {month}: {len(df)} dni ({time.time() - t0:.0f}s)")

    files = sorted(os.listdir(CACHE_DIR))
    df = pd.concat((pd.read_parquet(os.path.join(CACHE_DIR, f)) for f in files), ignore_index=True)
    df = df.drop_duplicates("date").sort_values("date").reset_index(drop=True)
    df["margin_long_share"] = df["margin_longs_btc"] / (df["margin_longs_btc"] + df["margin_shorts_btc"])
    return df


def update_recent() -> None:
    """Tryb na żywo (GitHub Actions, bez argumentów wiersza poleceń): dociąga bieżący i niekompletne
    miesiące; kompletne miesiące z cache zostają bez pobierania."""
    end = f"{pd.Timestamp.now(tz='UTC'):%Y-%m}"
    df = fetch_margin("2016-11", end)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Bitfinex: pozycje lewarowane long/short")
    parser.add_argument("--start", default="2016-11")
    parser.add_argument("--end", default=f"{date.today():%Y-%m}")
    args = parser.parse_args()

    df = fetch_margin(args.start, args.end)
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")


if __name__ == "__main__":
    main()
