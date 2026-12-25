"""Dzienna wariancja BTC liczona innymi sposobami niż w panelu (pomysł IV-21), w dobie UTC.

  rv_1m, rv_15m, rv_60m - pierwiastek z sumy kwadratów zwrotów 1-, 15- i 60-minutowych (Binance);
  rk_5m                 - realized kernel (Barndorff-Nielsen i in., 2008) z 5-minutowych zwrotów: jądro Parzena, 12 opóźnień (1 godzina),
                          odporny na odbijanie się ceny między kupnem i sprzedażą;
  rv_60m_cb             - 60-minutowa z Coinbase (BTC w USD, inna giełda i inna waluta niż Binance), z ceną zamknięcia doby r_cb.
Świece 1-minutowe czytamy z archiwum data.binance.vision miesiąc po miesiącu i zapisujemy tylko dzienną sumę.

Uruchomienie z katalogu głównego repo (ok. 1-2 min, ok. 300 MB pobierania, bez zapisu świec):
    python -m src.market.rv_measures
Wynik: data/raw/market/rv_measures_daily.parquet
"""
import io
import os
import zipfile
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import requests

from src.market.binance_klines import BASE, OUT_5M, START, SYMBOL

RAW = os.path.join("data", "raw", "market")
OUT = os.path.join(RAW, "rv_measures_daily.parquet")


def rv(c: pd.Series, minutes: int, share: float = 0.9) -> pd.Series:
    r = np.log(c).diff()
    r[c.index.to_series().diff() != pd.Timedelta(minutes=minutes)] = np.nan
    g = (r ** 2).groupby(r.index.normalize())
    return np.sqrt(g.sum()).where(g.count() >= share * 1440 / minutes)


def _month(url: str) -> pd.Series | None:
    q = requests.get(url, timeout=120)
    if q.status_code == 404:
        return None
    q.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(q.content)) as z:
        d = pd.read_csv(z.open(z.namelist()[0]), header=None, usecols=[0, 4], names=["t", "c"], skiprows=0, low_memory=False)
    d = d.apply(pd.to_numeric, errors="coerce").dropna()
    t = d["t"].astype("int64")
    s = pd.Series(d["c"].to_numpy(), index=pd.to_datetime(np.where(t > 10 ** 14, t // 1000, t), unit="ms"))
    return s[~s.index.duplicated()].sort_index()


def minute() -> pd.Series:
    now = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    first = now.replace(day=1)
    urls = [f"{BASE}/monthly/klines/{SYMBOL}/1m/{SYMBOL}-1m-{m:%Y-%m}.zip" for m in pd.date_range(START, first - pd.Timedelta(days=1), freq="MS")]
    urls += [f"{BASE}/daily/klines/{SYMBOL}/1m/{SYMBOL}-1m-{d:%Y-%m-%d}.zip" for d in pd.date_range(first, now - pd.Timedelta(days=1))]
    with ThreadPoolExecutor(4) as ex:
        parts = [rv(s, 1) for s in ex.map(_month, urls) if s is not None]
    return pd.concat(parts).groupby(level=0).first()


def kernel(c: pd.Series, H: int = 12) -> pd.Series:
    r = np.log(c).diff()
    r[c.index.to_series().diff() != pd.Timedelta(minutes=5)] = np.nan
    day, ok = r.index.normalize(), r.notna().groupby(r.index.normalize()).sum()
    x, tot = r.fillna(0), None
    for h in range(H + 1):
        u = h / (H + 1)
        w = 1 - 6 * u ** 2 + 6 * u ** 3 if u <= 0.5 else 2 * (1 - u) ** 3
        g = (x * x.shift(h).where(pd.Series(day, x.index).shift(h) == day, 0)).groupby(day).sum()
        tot = g * w if tot is None else tot + 2 * w * g
    return np.sqrt(tot.clip(lower=1e-8)).where(ok >= 270)


def main() -> None:
    c5 = pd.read_parquet(OUT_5M).set_index("ts")["close"]
    end = lambda s, m: s[(s.index.minute + 5) % m == 0].pipe(lambda x: x.set_axis(x.index + pd.Timedelta(minutes=5 - m)))    # świeca m-minutowa oznaczona początkiem
    cb = pd.read_parquet(os.path.join(RAW, "coinbase_hourly.parquet")).set_index("ts")["close"].sort_index()
    d = pd.DataFrame({"rv_5m": rv(c5, 5), "rv_1m": minute(), "rv_15m": rv(end(c5, 15), 15), "rv_60m": rv(end(c5, 60), 60), "rk_5m": kernel(c5), "rv_60m_cb": rv(cb, 60, 0.8)})
    last = cb.groupby(cb.index.normalize()).last()
    d["r_cb"] = np.log(last).diff()
    d.rename_axis("date").reset_index().to_parquet(OUT, index=False)
    x = d.loc["2018-02-01":]
    print("dni:", x.notna().sum().to_dict(), "| ostatni:", x["rv_5m"].last_valid_index().date())
    print("mediana stosunku do 5 min:", (x.div(x["rv_5m"], axis=0)).median().round(3).to_dict()); print("korelacja log:\n", np.log(x.drop(columns="r_cb")).corr().round(3).to_string())


if __name__ == "__main__":
    main()
