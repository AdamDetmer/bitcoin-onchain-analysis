"""Świece 5-minutowe BTC/USDT z oficjalnego archiwum Binance (data.binance.vision) i dzienna
zmienność zrealizowana z 5-minutowych zwrotów.

Dlaczego nie CryptoDataDownload (src/market/price_hourly.py): od 2025 r. podaje zwykle 22 z 24
godzin na dobę, więc część dni wypadała, a RV pozostałych była zaniżona. Archiwum Binance jest
kompletne, a 5 minut to standardowa częstotliwość w literaturze RV (Andersen i in., 2001;
Liu, Patton i Sheppard, 2015) - 288 zwrotów na dobę zamiast 24.

Miesięczne paczki (data/spot/monthly/klines/...) dla zamkniętych miesięcy, dzienne dla bieżącego.
Pobrane zipy są trzymane w data/raw/market/binance_5m/, więc ponowne uruchomienie dociąga tylko
brakujące pliki.

Archiwum publikuje paczkę dnia D dopiero ok. 02:40 UTC dnia D+1, a prognoza na żywo (src/live) rusza
zaraz po północy UTC. Dni zamknięte, których nie ma jeszcze w archiwum, uzupełniamy więc tymi samymi
świecami z publicznego API Binance (REST /api/v3/klines; najpierw data-api.binance.vision - serwer
tylko z danymi rynkowymi). Świece z API nie są zapisywane do zipów; gdy pojawi się paczka dzienna,
zastępuje je. Tryb --recent (prognozy na żywo, GitHub Actions) przelicza RV tylko dla ostatnich dni
i dopisuje ją do istniejącego pliku RV - bez pobierania całej historii świec.

Wynik:
    data/raw/market/btc_5m.parquet                 - świece (ts UTC, ohlc, wolumen, liczba transakcji)
    data/raw/market/btc_realized_vol_daily.parquet - date, rv, rv_bv (bipower), n_obs (zastępuje
                                                     plik z price_hourly; te same nazwy kolumn rv)
Uruchomienie z katalogu głównego repo:
    python -m src.market.binance_klines
    python -m src.market.binance_klines --recent     # tylko ostatnie dni (prognozy na żywo)
"""
from __future__ import annotations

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
REST_HOSTS = ("https://data-api.binance.vision", "https://api.binance.com", "https://api1.binance.com",
              "https://api4.binance.com")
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


def _rest_day(day: pd.Timestamp) -> pd.DataFrame:
    """Świece 5m dnia UTC z publicznego API (288 świec, dwa zapytania po maks. 1000 nie są potrzebne)."""
    start = int(day.timestamp() * 1000)
    end = int((day + pd.Timedelta(days=1)).timestamp() * 1000) - 1
    last_err = None
    for host in REST_HOSTS:
        try:
            r = requests.get(f"{host}/api/v3/klines", params={"symbol": SYMBOL, "interval": INTERVAL,
                             "startTime": start, "endTime": end, "limit": 1000}, timeout=30)
            if r.status_code != 200:
                last_err = f"{host}: HTTP {r.status_code}"
                continue
            df = pd.DataFrame(r.json(), columns=COLS)
            df["ts"] = pd.to_datetime(df["open_time"].astype("int64"), unit="ms")
            keep = ["ts", "open", "high", "low", "close", "volume_btc", "volume_usdt", "trades"]
            return df[keep].astype({c: float for c in keep[1:]})
        except requests.RequestException as exc:
            last_err = f"{host}: {type(exc).__name__}"
    raise RuntimeError(f"API Binance niedostępne dla {day:%Y-%m-%d} ({last_err})")


def _archive_day(day: pd.Timestamp) -> pd.DataFrame | None:
    """Świece dnia z paczki dziennej archiwum (None, jeśli jeszcze jej nie ma)."""
    os.makedirs(ZIP_DIR, exist_ok=True)
    name = f"{SYMBOL}-{INTERVAL}-{day:%Y-%m-%d}.zip"
    p = os.path.join(ZIP_DIR, name)
    return _read(p) if _get(f"{BASE}/daily/klines/{SYMBOL}/{INTERVAL}/{name}", p) else None


def _fill_recent(k: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    """Dokłada świece z API dla zamkniętych dni UTC po ostatniej pełnej dobie w k."""
    yesterday = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    last = k["ts"].max().normalize() if len(k) else yesterday
    if len(k) and (k["ts"] >= last).sum() < 288:            # ostatnia doba niepełna -> uzupełniamy ją też
        last -= pd.Timedelta(days=1)
    days = pd.date_range(last + pd.Timedelta(days=1), yesterday, freq="D")
    extra = [_rest_day(d) for d in days]
    if extra:
        k = pd.concat([k] + extra).drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
    return k, [f"{d:%Y-%m-%d}" for d in days]


def update_recent(days_back: int = 3) -> None:
    """Tryb na żywo: RV dla ostatnich dni (archiwum dzienne, a gdy go brak - API) dopisana do pliku RV."""
    rv_old = pd.read_parquet(OUT_RV)
    yesterday = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    first = min(rv_old.loc[rv_old["rv"].notna(), "date"].max() + pd.Timedelta(days=1),
                yesterday - pd.Timedelta(days=days_back - 1))
    days = pd.date_range(first - pd.Timedelta(days=1), yesterday, freq="D")   # dzień wcześniej: zwrot 00:00
    frames, src = [], {}
    for d in days:
        a = _archive_day(d)
        if a is not None and len(a) >= MIN_OBS:
            frames.append(a); src[d] = "archiwum"
        else:
            frames.append(_rest_day(d)); src[d] = "API"
    k = pd.concat(frames).drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
    new = realized_volatility(k)
    new = new[new["date"] >= first]
    rv = pd.concat([rv_old[rv_old["date"] < first], new]).sort_values("date").reset_index(drop=True)
    rv.to_parquet(OUT_RV, index=False)
    print("RV (tryb na żywo): " + ", ".join(f"{d:%Y-%m-%d} {src[d]}" for d in days if d >= first) +
          f" -> {OUT_RV}, ostatni dzień {rv.loc[rv['rv'].notna(), 'date'].max():%Y-%m-%d}")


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
    try:
        k, api_days = _fill_recent(k)
        if api_days:
            print(f"Dni spoza archiwum uzupełnione z API Binance: {', '.join(api_days)}")
    except RuntimeError as exc:
        print(f"Uwaga: {exc}")
    k.to_parquet(OUT_5M, index=False)
    expected = pd.date_range(k["ts"].min(), k["ts"].max(), freq="5min")
    print(f"Świece 5m: {len(k):,} ({k['ts'].min()} - {k['ts'].max()}), brakuje {len(expected.difference(k['ts'])):,} "
          f"({100 * len(expected.difference(k['ts'])) / len(expected):.2f}%) -> {OUT_5M}")
    rv = realized_volatility(k)
    rv.to_parquet(OUT_RV, index=False)
    print(f"RV: {rv['rv'].notna().sum()} dni, {rv['rv'].isna().sum()} bez RV (< {MIN_OBS} zwrotów) -> {OUT_RV}")


if __name__ == "__main__":
    import sys
    update_recent() if "--recent" in sys.argv else main()
