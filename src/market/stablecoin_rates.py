"""Godzinowe kursy innych stablecoinów do dolara: USDC i DAI (trzecia lista pomysłów, pkt 4).

Potrzebne, żeby sprawdzić, czy sygnał ukryty w premii Coinbase to kłopoty samego USDT, czy ogólny brak dolarów na rynku krypto (src.risk.stablecoin_parts).
Źródła darmowe i bez klucza:
- dai_usd: Coinbase, para DAI-USD (od 2020 r.; para wycofana, archiwum działa),
- usdc_usdt: Binance, para USDCUSDT, archiwum data.binance.vision (przerwa 10.2022-02.2023, gdy giełda wycofała parę),
- usdc_usd: usdc_usdt razy kurs USDT/USD z src.market.usdt_rate. Coinbase nie notuje USDC do dolara, bo wymienia je 1:1.

    python -m src.market.stablecoin_rates      (ok. 6 min)
Wynik: data/raw/market/stablecoin_rates_hourly.parquet
"""
from __future__ import annotations

import io
import os
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests

RAW = os.path.join("data", "raw", "market")
OUT = os.path.join(RAW, "stablecoin_rates_hourly.parquet")
COINBASE = "https://api.exchange.coinbase.com/products/DAI-USD/candles"
BINANCE = "https://data.binance.vision/data/spot/{0}/klines/USDCUSDT/1h/USDCUSDT-1h-{1}.zip"


def get(url: str, **params) -> requests.Response | None:
    for k in range(6):
        try:
            r = requests.get(url, params=params, timeout=60)
        except requests.RequestException:
            time.sleep(3 * (k + 1))
            continue
        if r.status_code == 404:
            return None
        if r.status_code == 200:
            return r
        time.sleep(3 * (k + 1))
    raise RuntimeError(f"nie udało się pobrać {url}")


def dai(start: str = "2020-01-01") -> pd.Series:
    now, rows = pd.Timestamp.now("UTC").tz_localize(None).floor("h"), []
    for a in pd.date_range(start, now, freq="300h"):
        r = get(COINBASE, granularity=3600, start=a.isoformat() + "Z", end=(a + pd.Timedelta(hours=299)).isoformat() + "Z")
        rows += r.json() if r is not None else []
        time.sleep(0.12)                                                           # limit publiczny: 10 zapytań na sekundę
    d = pd.DataFrame(rows, columns=["t", "low", "high", "open", "close", "volume"]).drop_duplicates("t")
    return pd.Series(d["close"].astype(float).to_numpy(), index=pd.to_datetime(d["t"], unit="s")).sort_index()


def binance(start: str = "2018-12") -> pd.Series:
    today = pd.Timestamp.now("UTC").tz_localize(None).normalize()
    months = [("monthly", f"{m}") for m in pd.period_range(start, today.to_period("M") - 1, freq="M")]
    days = [("daily", f"{d:%Y-%m-%d}") for d in pd.date_range(today.replace(day=1), today - pd.Timedelta(days=1))]

    def one(x: tuple[str, str]) -> pd.Series | None:
        r = get(BINANCE.format(*x))
        if r is None:
            return None
        with zipfile.ZipFile(io.BytesIO(r.content)) as z:
            d = pd.read_csv(z.open(z.namelist()[0]), header=None, usecols=[0, 4], names=range(12))
        d = d[pd.to_numeric(d[0], errors="coerce").notna()].astype(float)
        unit = d[0] // 10 ** 12 > 10                                               # od 2025 r. znaczniki w mikrosekundach
        return pd.Series(d[4].to_numpy(), index=pd.to_datetime((d[0] / unit.map({True: 1000, False: 1})).astype("int64"), unit="ms"))
    with ThreadPoolExecutor(8) as ex:
        parts = [p for p in ex.map(one, months + days) if p is not None]
    s = pd.concat(parts).sort_index()
    return s[~s.index.duplicated()]


def main() -> None:
    u = pd.read_parquet(os.path.join(RAW, "usdt_usd_hourly.parquet")).set_index("ts")["usdt_usd"]
    with ThreadPoolExecutor(2) as ex:
        a, b = ex.submit(dai), ex.submit(binance)
        d = pd.concat({"dai_usd": a.result(), "usdc_usdt": b.result()}, axis=1, sort=True)
    d["usdc_usd"] = d["usdc_usdt"] * u.reindex(d.index)
    d.rename_axis("ts").reset_index().to_parquet(OUT, index=False)
    print(d.describe(percentiles=[.001, .01, .5, .99, .999]).round(4).to_string())
    print((d.notna().groupby(d.index.year).mean() * 100).round(0).to_string())
    print("odchylenie USDC w czasie upadku SVB, 11.03.2023:", d.loc["2023-03-11"].min().round(3).to_dict())


if __name__ == "__main__":
    main()
