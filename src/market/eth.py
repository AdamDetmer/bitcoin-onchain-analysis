"""Dane dla Ethereum - do powtórzenia H8 na drugiej kryptowalucie (src.risk.eth_replication).

Te same źródła i przeliczenia co dla BTC (moduły src.market.*, tylko inny symbol). Wszystko darmowe i bez klucza:
  klines    Binance ETHUSDT, świece 5-minutowe -> cena, wolumen, RV, zakres dnia, godzinowe zamknięcia
  dvol, funding   Deribit: zmienność implikowana ETH (od 24.03.2021), funding ETH-PERPETUAL
  binance_funding Binance ETHUSDT perpetual
  margin    Bitfinex: pozycje lewarowane ETH/USD, dane godzinowe od 22.02.2021
  coinbase  godzinowe ETH-USD -> premia Coinbase
  upbit     KRW-ETH -> kimchi premium (kurs USD/KRW z pliku BTC)
  netflow   Coin Metrics Community: przepływy ETH na giełdy
  cot       CFTC: kontrakt ETHER CASH SETTLED (146021), od 04.2021
  etf       spotowe ETF-y na ETH od 23.07.2024, DefiLlama (Farside blokuje pobieranie)
Pozycje traderów Binance: src.market.positioning_alt (positioning_ethusdt.parquet).
Brak dla ETH: CDD i wiek monet (to miary łańcucha Bitcoina), opcje (pobieranie 6-7 h), premia ETHE.

Uruchomienie z katalogu głównego repo:
    python -m src.market.eth                 # wszystko, źródła równolegle; gotowe pliki pomija
    python -m src.market.eth --only margin
Wynik: data/raw/market/eth/<źródło>.parquet
"""
from __future__ import annotations

import argparse
import os
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import requests

DIR = os.path.join("data", "raw", "market", "eth")
START, COIN = "2020-06", "ETH"          # src.market.sol podstawia tu SOL


def klines() -> pd.DataFrame:
    import src.market.binance_klines as m
    m.SYMBOL, m.START, m.ZIP_DIR = COIN + "USDT", pd.Timestamp(START), os.path.join(DIR, "5m_zip")
    k = pd.concat([m._read(p) for p in m.download()]).drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
    k["hour"] = k["ts"].dt.floor("h")
    k.groupby("hour")["close"].last().rename("close").rename_axis("ts").reset_index().to_parquet(os.path.join(DIR, "hourly.parquet"), index=False)
    g = k.groupby(k["ts"].dt.normalize())
    d = pd.DataFrame({"price": g["close"].last(), "high": g["high"].max(), "low": g["low"].min(), "total_volume": g["volume_usdt"].sum()})
    d.index.name = "date"
    return d.reset_index().merge(m.realized_volatility(k), on="date", how="left")


def dvol() -> pd.DataFrame:
    import src.market.deribit as m
    end, rows, cur = int(time.time() * 1000), [], m._ms("2021-03-01")
    while cur < end:
        e = min(cur + 500 * m.DAY_MS, end)
        rows += m._get("get_volatility_index_data", {"currency": "ETH", "resolution": "1D", "start_timestamp": cur, "end_timestamp": e})["data"]
        cur = e + 1
    d = pd.DataFrame(rows, columns=["ts", "o", "h", "l", "dvol_combined"])
    d["date"] = pd.to_datetime(d["ts"], unit="ms").dt.normalize()
    return d[["date", "dvol_combined"]].drop_duplicates("date").sort_values("date")


def funding() -> pd.DataFrame:
    import src.market.deribit as m
    end, rows, cur = int(time.time() * 1000), [], m._ms("2020-06-01")
    while cur < end:
        e = min(cur + 30 * m.DAY_MS, end)
        rows += m._get("get_funding_rate_history", {"instrument_name": "ETH-PERPETUAL", "start_timestamp": cur, "end_timestamp": e})
        cur = e + 1
    d = pd.DataFrame(rows)
    d["date"] = pd.to_datetime(d["timestamp"], unit="ms").dt.normalize()
    return d.groupby("date")["interest_8h"].mean().rename("funding_8h_mean").reset_index()


def binance_funding() -> pd.DataFrame:
    import src.market.binance_futures as m
    m.SYMBOL = COIN + "USDT"
    now = pd.Period(pd.Timestamp.now(tz="UTC").tz_localize(None), freq="M")
    return pd.concat([m.funding_month(x) for x in pd.period_range(START, now, freq="M")], ignore_index=True)


def margin() -> pd.DataFrame:
    """Dane godzinowe (od 22.02.2021): 10 000 punktów na zapytanie = ponad rok, więc wystarcza ok. 12 zapytań.
    Minutowe, jak dla BTC, trafiały na limit API (429, przerwa 300 s). Wartość dnia = ostatnia godzina, jak dla BTC."""
    out = {}
    for side in ("long", "short"):
        pts, start = [], int(pd.Timestamp("2021-02-22").timestamp() * 1000)
        while True:
            for _ in range(5):
                r = requests.get(f"https://api-pub.bitfinex.com/v2/stats1/pos.size:1h:t{COIN}USD:{side}/hist", params={"start": start, "limit": 10000, "sort": 1}, timeout=60)
                if r.status_code != 429:
                    break
                time.sleep(int(r.headers.get("Retry-After") or 300) + 5)
            r.raise_for_status()
            b = r.json()
            pts += b
            time.sleep(5)
            if len(b) < 10000:
                break
            start = b[-1][0] + 1
        x = pd.DataFrame(pts, columns=["ts", "v"]).drop_duplicates("ts").sort_values("ts")
        out[side] = x.groupby(pd.to_datetime(x["ts"], unit="ms").dt.normalize())["v"].last()
    d = pd.DataFrame(out).dropna()
    return (d["long"] / (d["long"] + d["short"])).rename("margin_long_share").rename_axis("date").reset_index()


def coinbase() -> pd.DataFrame:
    import src.market.coinbase_premium as m
    while not os.path.exists(os.path.join(DIR, "klines.parquet")):          # premia liczona względem ceny z Binance
        time.sleep(2)
    m.API, m.CACHE_DIR, m.BINANCE_HOURLY = m.API.replace("BTC-USD", COIN + "-USD"), os.path.join(DIR, "coinbase_cache"), os.path.join(DIR, "hourly.parquet")
    return m.premium_daily(m.fetch_coinbase(START))[["date", "coinbase_premium_pct"]]


def upbit() -> pd.DataFrame:
    rows, to = [], None
    while True:
        for a in range(1, 7):
            r = requests.get("https://api.upbit.com/v1/candles/days", params={"market": "KRW-" + COIN, "count": 200, **({"to": to} if to else {})}, timeout=60)
            if r.status_code != 429:
                break
            time.sleep(3 * a)
        r.raise_for_status()
        j = r.json()
        rows += j
        if len(j) < 200 or j[-1]["candle_date_time_utc"] < "2020-06":
            break
        to = j[-1]["candle_date_time_utc"] + "Z"
        time.sleep(0.3)
    d = pd.DataFrame({"date": pd.to_datetime([x["candle_date_time_utc"] for x in rows]).normalize(), "krw": [x["trade_price"] for x in rows]})
    return d.drop_duplicates("date").sort_values("date")


def netflow() -> pd.DataFrame:
    url, params, rows = "https://community-api.coinmetrics.io/v4/timeseries/asset-metrics", {"assets": "eth", "metrics": "FlowInExNtv,FlowOutExNtv", "frequency": "1d", "start_time": "2020-06-01", "page_size": 10000, "paging_from": "start"}, []
    while url:
        r = requests.get(url, params=params, timeout=120)
        r.raise_for_status()
        j = r.json()
        rows += j["data"]
        url, params = j.get("next_page_url"), None
        time.sleep(1)
    d = pd.DataFrame(rows)
    d["date"] = pd.to_datetime(d["time"]).dt.tz_localize(None).dt.normalize()
    d["ex_netflow_btc"] = pd.to_numeric(d["FlowInExNtv"], errors="coerce") - pd.to_numeric(d["FlowOutExNtv"], errors="coerce")      # nazwa jak dla BTC, jednostka ETH
    return d[["date", "ex_netflow_btc"]].sort_values("date")


def cot() -> pd.DataFrame:
    import src.market.cftc_cot as m
    m.CONTRACT = "146021"
    return m.to_daily(m.fetch_cot())[["date", "cot_assetmgr_net_pct"]]


def etf() -> pd.DataFrame:
    r = requests.get("https://etfs.llama.fi/flows", timeout=60)
    r.raise_for_status()
    d = pd.DataFrame([x for x in r.json() if x["gecko_id"] == "ethereum"])
    return pd.DataFrame({"date": pd.to_datetime(d["day"]).dt.tz_localize(None).dt.normalize(), "etf_flow_total_musd": d["total_flow_usd"].astype(float) / 1e6}).sort_values("date")


SOURCES = [klines, dvol, funding, binance_funding, margin, coinbase, upbit, netflow, cot, etf]


def one(fn) -> str:
    path, t0 = os.path.join(DIR, f"{fn.__name__}.parquet"), time.time()
    if os.path.exists(path):
        return f"{fn.__name__}: jest w cache"
    try:
        d = fn()
        d.to_parquet(path + ".tmp", index=False)
        os.replace(path + ".tmp", path)
        s = f"{fn.__name__}: {len(d)} dni, {d['date'].min():%Y-%m-%d} - {d['date'].max():%Y-%m-%d}, {time.time() - t0:.0f} s"
    except Exception as exc:
        s = f"{fn.__name__}: BŁĄD {exc!r}"[:300]
    print("== " + s, flush=True)
    return s


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only")
    a = ap.parse_args()
    os.makedirs(DIR, exist_ok=True)
    todo = [f for f in SOURCES if not a.only or f.__name__ == a.only]
    with ThreadPoolExecutor(len(todo)) as ex:
        res = list(ex.map(one, todo))
    print("\n".join(["Podsumowanie:"] + res))


if __name__ == "__main__":
    main()
