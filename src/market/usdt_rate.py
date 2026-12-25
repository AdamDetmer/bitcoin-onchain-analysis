"""Godzinowy kurs USDT/USD: Coinbase USDT-USD od 05.2021 (ta sama giełda co premia), wcześniej Bitfinex tUSTUSD (od 27.11.2018).

Oba źródła są darmowe i bez klucza. Bitfinex ma własne odchylenie dolara, więc tam, gdzie się da, używamy Coinbase; obie kolumny zostają.

Potrzebny do oczyszczenia premii Coinbase: src.market.coinbase_premium porównuje cenę w USD z ceną w USDT.

Uruchomienie z katalogu głównego repo (ok. 1 min):
    python -m src.market.usdt_rate
Wynik: data/raw/market/usdt_usd_hourly.parquet (ts, bitfinex, coinbase, usdt_usd)
"""
import os
import time

import pandas as pd
import requests

OUT = os.path.join("data", "raw", "market", "usdt_usd_hourly.parquet")
API = "https://api-pub.bitfinex.com/v2/candles/trade:1h:tUSTUSD/hist"


def fetch(start: str = "2018-11-27") -> pd.DataFrame:
    cur, rows = int(pd.Timestamp(start, tz="UTC").timestamp() * 1000), []
    while True:
        for attempt in range(6):
            r = requests.get(API, params={"limit": 10000, "sort": 1, "start": cur}, timeout=60)
            if r.status_code != 429 and r.status_code < 500:
                break
            time.sleep(15 * (attempt + 1))
        r.raise_for_status()
        part = r.json()
        rows += part
        if len(part) < 10000:
            break
        cur = part[-1][0] + 1
        time.sleep(3)
    d = pd.DataFrame(rows, columns=["ms", "open", "close", "high", "low", "volume"])
    d["ts"] = pd.to_datetime(d["ms"], unit="ms")
    return d.drop_duplicates("ts").sort_values("ts")[["ts", "close"]].rename(columns={"close": "bitfinex"})


def fetch_coinbase(start: str = "2021-05-04") -> pd.DataFrame:
    from concurrent.futures import ThreadPoolExecutor
    now = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("h")

    def one(a):
        b = min(a + pd.Timedelta(hours=299), now)
        for attempt in range(8):
            r = requests.get("https://api.exchange.coinbase.com/products/USDT-USD/candles",
                             params={"granularity": 3600, "start": a.isoformat(), "end": b.isoformat()}, timeout=60)
            if r.status_code != 429 and r.status_code < 500:
                break
            time.sleep(3 * (attempt + 1))
        r.raise_for_status()
        time.sleep(0.6)                                   # 3 wątki: ok. 4 zapytania na sekundę, poniżej limitu API
        return [(x[0], x[4]) for x in r.json()]

    with ThreadPoolExecutor(3) as ex:
        rows = [x for part in ex.map(one, pd.date_range(start, now, freq="300h")) for x in part]
    d = pd.DataFrame(rows, columns=["s", "coinbase"])
    d["ts"] = pd.to_datetime(d["s"], unit="s")
    return d.drop_duplicates("ts")[["ts", "coinbase"]]


def main() -> None:
    d = fetch().merge(fetch_coinbase(), on="ts", how="outer").sort_values("ts")
    d["usdt_usd"] = d["coinbase"].fillna(d["bitfinex"])
    d.to_parquet(OUT, index=False)
    print(f"USDT/USD: {len(d):,} godzin ({d['ts'].min()} - {d['ts'].max()}), mediana {d['usdt_usd'].median():.4f}, "
          f"min {d['usdt_usd'].min():.4f}, maks. {d['usdt_usd'].max():.4f}")


if __name__ == "__main__":
    main()
