"""Świece 5-minutowe BTC/USDT z oficjalnego archiwum Binance (data.binance.vision) i dzienna
zmienność zrealizowana z 5-minutowych zwrotów.

Dlaczego nie CryptoDataDownload (src/market/price_hourly.py): od 2025 r. podaje zwykle 22 z 24
godzin na dobę, więc część dni wypadała, a RV pozostałych była zaniżona. Archiwum Binance jest
kompletne, a 5 minut to standardowa częstotliwość w literaturze RV (Andersen i in., 2001;
Liu, Patton i Sheppard, 2015) - 288 zwrotów na dobę zamiast 24.

Miesięczne paczki (data/spot/monthly/klines/...) dla zamkniętych miesięcy, dzienne dla bieżącego.
Pobrane zipy są trzymane w data/raw/market/binance_5m/, więc ponowne uruchomienie dociąga tylko
brakujące pliki.

Wynik:
    data/raw/market/btc_5m.parquet                 - świece (ts UTC, ohlc, wolumen, liczba transakcji)
    data/raw/market/btc_realized_vol_daily.parquet - date, rv, rv_bv (bipower), n_obs (zastępuje
                                                     plik z price_hourly; te same nazwy kolumn rv)
Uruchomienie z katalogu głównego repo:
    python -m src.market.binance_klines
"""
import io
import os
import zipfile

import numpy as np
import pandas as pd
import requests

BASE = "https://data.binance.vision/data/spot"
SYMBOL, INTERVAL = "BTCUSDT", "5m"
START = pd.Timestamp("2017-08-01")
ZIP_DIR = os.path.join("data", "raw", "market", "binance_5m")
OUT_5M = os.path.join("data", "raw", "market", "btc_5m.parquet")
OUT_RV = os.path.join("data", "raw", "market", "btc_realized_vol_daily.parquet")
COLS = ["open_time", "open", "high", "low", "close", "volume_btc", "close_time", "volume_usdt", "trades",
        "taker_buy_btc", "taker_buy_usdt", "ignore"]
MIN_OBS = 270          # min. 5-minutowych zwrotów w dobie (z 288), inaczej RV = brak


def _get(url: str, path: str) -> bool:
    if os.path.exists(path):
        return True
    r = requests.get(url, timeout=120)
    if r.status_code == 404:
        return False
    r.raise_for_status()
    with open(path, "wb") as f:
        f.write(r.content)
    return True


def download() -> list[str]:
    os.makedirs(ZIP_DIR, exist_ok=True)
    today = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    this_month = today.replace(day=1)
    paths = []
    for m in pd.date_range(START, this_month - pd.Timedelta(days=1), freq="MS"):
        name = f"{SYMBOL}-{INTERVAL}-{m:%Y-%m}.zip"
        p = os.path.join(ZIP_DIR, name)
        if _get(f"{BASE}/monthly/klines/{SYMBOL}/{INTERVAL}/{name}", p):
            paths.append(p)
    for d in pd.date_range(this_month, today - pd.Timedelta(days=1), freq="D"):
        name = f"{SYMBOL}-{INTERVAL}-{d:%Y-%m-%d}.zip"
        p = os.path.join(ZIP_DIR, name)
        if _get(f"{BASE}/daily/klines/{SYMBOL}/{INTERVAL}/{name}", p):
            paths.append(p)
    # dzienne pliki z poprzednich miesięcy są zbędne, gdy jest już paczka miesięczna
    for f in os.listdir(ZIP_DIR):
        if f.count("-") == 4 and f[len(SYMBOL) + len(INTERVAL) + 2:][:7] < f"{this_month:%Y-%m}":
            os.remove(os.path.join(ZIP_DIR, f))
    return paths


def _read(path: str) -> pd.DataFrame:
    with zipfile.ZipFile(path) as z:
        raw = z.open(z.namelist()[0]).read()
    df = pd.read_csv(io.BytesIO(raw), header=None, names=COLS)
    if not str(df.iloc[0, 0]).isdigit():          # niektóre pliki mają nagłówek
        df = df.iloc[1:].astype({"open_time": "int64"})
    t = df["open_time"].astype("int64")
    unit = np.where(t > 10 ** 14, "us", "ms")      # od 2025 r. Binance podaje mikrosekundy
    df["ts"] = pd.to_datetime(np.where(unit == "us", t // 1000, t), unit="ms")
    keep = ["ts", "open", "high", "low", "close", "volume_btc", "volume_usdt", "trades"]
    return df[keep].astype({c: float for c in keep[1:]})


def realized_volatility(k: pd.DataFrame) -> pd.DataFrame:
    """RV = pierwiastek z sumy kwadratów 5-min log-zwrotów w dobie UTC (zwroty tylko między kolejnymi
    świecami, więc luka w danych nie daje sztucznego skoku). rv_bv - wariant odporny na skoki
    (bipower variation, Barndorff-Nielsen i Shephard, 2004)."""
    s = k.set_index("ts")["close"]
    r = np.log(s).diff()
    r[s.index.to_series().diff() != pd.Timedelta(minutes=5)] = np.nan
    day = r.index.normalize()
    absr = r.abs()
    bv_terms = (absr * absr.shift(1)).where(day == pd.Series(day, index=r.index).shift(1))
    g = pd.DataFrame({"r2": r ** 2, "bv": bv_terms, "ok": r.notna()}).groupby(day)
    daily = pd.DataFrame({
        "rv": np.sqrt(g["r2"].sum()),
        "rv_bv": np.sqrt((np.pi / 2) * g["bv"].sum()),
        "n_obs": g["ok"].sum(),
    })
    daily.loc[daily["n_obs"] < MIN_OBS, ["rv", "rv_bv"]] = np.nan
    daily.index.name = "date"
    return daily.reset_index()


def main() -> None:
    paths = download()
    k = pd.concat([_read(p) for p in sorted(paths)]).drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
    k.to_parquet(OUT_5M, index=False)
    expected = pd.date_range(k["ts"].min(), k["ts"].max(), freq="5min")
    print(f"Świece 5m: {len(k):,} ({k['ts'].min()} - {k['ts'].max()}), brakuje {len(expected.difference(k['ts'])):,} "
          f"({100 * len(expected.difference(k['ts'])) / len(expected):.2f}%) -> {OUT_5M}")
    rv = realized_volatility(k)
    rv.to_parquet(OUT_RV, index=False)
    print(f"RV: {rv['rv'].notna().sum()} dni, {rv['rv'].isna().sum()} bez RV (< {MIN_OBS} zwrotów) -> {OUT_RV}")


if __name__ == "__main__":
    main()
