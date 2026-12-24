"""Kontrakty perpetual BTCUSDT na Binance (największy rynek lewarowany): "wieloryby vs tłum".

Źródło: publiczne archiwum data.binance.vision (pliki dzienne, bez klucza API).
Z plików "metrics" (co 5 minut, od 09.2020) liczymy wartości dzienne:
- oi_btc, oi_usd            - otwarte pozycje (stan na koniec dnia),
- top_pos_ls                - long/short NAJWIĘKSZYCH traderów (top 20% wg salda), ważone pozycją,
- top_acc_ls                - long/short największych traderów liczony kontami,
- all_acc_ls                - long/short WSZYSTKICH kont (tłum),
- taker_ls                  - wolumen agresywnych kupujących / sprzedających,
- whale_crowd_gap           - log(top_pos_ls) - log(all_acc_ls): > 0 gdy duzi są bardziej "long" niż tłum (H4).
Z plików "fundingRate" (od 01.2020) - średni dzienny funding Binance. Bieżący miesiąc nie ma jeszcze pliku
miesięcznego: próbujemy publicznego API fapi.binance.com, a gdy jest niedostępne (np. GitHub Actions w USA - kod
451), odtwarzamy funding z 1-minutowego indeksu premii z archiwum dziennego (premiumIndexKlines) według wzoru
Binance: F = P + clamp(0,01% - P, -0,05%, +0,05%), gdzie P to średnia ważona rosnąco premii z 8 godzin przed
naliczeniem. Sprawdzenie na 09-11.2026 (272 naliczenia): korelacja z rzeczywistym fundingiem 0,989, dziennie
0,994, średni błąd 2e-6 przy średniej |F| 5e-5.

Cache: data/raw/market/binance_futures/{metrics,funding}/RRRR-MM.parquet; przerwane
pobieranie wznawia się od brakującego miesiąca.

Uruchomienie z katalogu głównego repo (ok. 15-20 minut):
    python -m src.market.binance_futures
"""
import io
import os
import time
import zipfile
from datetime import date

import numpy as np
import pandas as pd
import requests

BASE = "https://data.binance.vision/data/futures/um"
SYMBOL = "BTCUSDT"
CACHE = os.path.join("data", "raw", "market", "binance_futures")
OUT_PATH = os.path.join("data", "raw", "market", "binance_futures_daily.parquet")
METRICS_START, FUNDING_START = "2020-09", "2020-01"
PAUSE_S = 0.1
METRIC_COLS = ["create_time", "symbol", "sum_open_interest", "sum_open_interest_value",
               "count_toptrader_long_short_ratio", "sum_toptrader_long_short_ratio",
               "count_long_short_ratio", "sum_taker_long_short_vol_ratio"]


def _get_zip_csv(url: str) -> str | None:
    for attempt in range(1, 7):
        try:
            resp = requests.get(url, timeout=120)
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
            time.sleep(10 * attempt)
            continue
        if resp.status_code == 404:
            return None
        if resp.status_code == 429 or resp.status_code >= 500:
            time.sleep(10 * attempt)
            continue
        resp.raise_for_status()
        time.sleep(PAUSE_S)
        try:
            z = zipfile.ZipFile(io.BytesIO(resp.content))
        except zipfile.BadZipFile:
            time.sleep(10 * attempt)
            continue
        return z.read(z.namelist()[0]).decode()
    raise RuntimeError(f"Binance: nie udało się pobrać {url}")


def _read_csv(text: str, cols: list[str]) -> pd.DataFrame:
    """Starsze pliki bywają bez nagłówka - dodajemy go wtedy sami."""
    has_header = not text[:1].isdigit()
    return pd.read_csv(io.StringIO(text), header=0 if has_header else None,
                       names=None if has_header else cols)


def metrics_day(day: pd.Timestamp) -> dict | None:
    text = _get_zip_csv(f"{BASE}/daily/metrics/{SYMBOL}/{SYMBOL}-metrics-{day:%Y-%m-%d}.zip")
    if text is None:
        return None
    df = _read_csv(text, METRIC_COLS)
    num = df[METRIC_COLS[2:]].apply(pd.to_numeric, errors="coerce")
    num = num.mask(num <= 0)                  # zera = przerwy w zapisie, nie prawdziwe wartości
    if num.dropna(how="all").empty:
        return None
    oi = num["sum_open_interest"].dropna()
    oi_usd = num["sum_open_interest_value"].dropna()
    # proporcje uśredniamy w logarytmach (symetrycznie dla longów i shortów)
    logmean = lambda c: float(np.exp(np.log(num[c]).mean())) if num[c].notna().any() else np.nan
    return {
        "date": day,
        "oi_btc": float(oi.iloc[-1]) if len(oi) else np.nan,
        "oi_usd": float(oi_usd.iloc[-1]) if len(oi_usd) else np.nan,
        "top_pos_ls": logmean("sum_toptrader_long_short_ratio"),
        "top_acc_ls": logmean("count_toptrader_long_short_ratio"),
        "all_acc_ls": logmean("count_long_short_ratio"),
        "taker_ls": logmean("sum_taker_long_short_vol_ratio"),
        "metrics_obs": int(num["sum_open_interest"].notna().sum()),
    }


def funding_month(month: pd.Period) -> pd.DataFrame:
    text = _get_zip_csv(f"{BASE}/monthly/fundingRate/{SYMBOL}/{SYMBOL}-fundingRate-{month}.zip")
    if text is None:
        # bieżący miesiąc nie ma jeszcze pliku miesięcznego - pobieramy publiczne API (bez klucza)
        start = int(month.start_time.timestamp() * 1000)
        try:
            resp = requests.get("https://fapi.binance.com/fapi/v1/fundingRate",
                                params={"symbol": SYMBOL, "startTime": start, "limit": 1000}, timeout=60)
        except requests.RequestException:
            resp = None
        if resp is None or not resp.ok:
            return funding_from_premium(month)
        df = pd.DataFrame(resp.json())
        if df.empty:
            return pd.DataFrame(columns=["date", "binance_funding_8h"])
        df["t"] = pd.to_datetime(df["fundingTime"], unit="ms")
        df["rate"] = pd.to_numeric(df["fundingRate"])
    else:
        df = _read_csv(text, ["calc_time", "funding_interval_hours", "last_funding_rate"])
        df["t"] = pd.to_datetime(df["calc_time"], unit="ms")
        df["rate"] = pd.to_numeric(df["last_funding_rate"])
        if "funding_interval_hours" in df:     # przeliczamy na stopę 8-godzinną
            df["rate"] = df["rate"] * 8 / pd.to_numeric(df["funding_interval_hours"]).replace(0, 8)
    df = df[df["t"].dt.to_period("M") == month]
    out = df.groupby(df["t"].dt.normalize())["rate"].mean().rename("binance_funding_8h")
    out.index.name = "date"
    return out.reset_index()


def _premium_day(day: pd.Timestamp) -> pd.Series | None:
    """1-minutowy indeks premii (close) z archiwum dziennego; None, gdy pliku jeszcze nie ma."""
    text = _get_zip_csv(f"{BASE}/daily/premiumIndexKlines/{SYMBOL}/1m/{SYMBOL}-1m-{day:%Y-%m-%d}.zip")
    if text is None:
        return None
    df = _read_csv(text, ["open_time", "open", "high", "low", "close"]).iloc[:, :5]
    df.columns = ["open_time", "open", "high", "low", "close"]
    return pd.Series(pd.to_numeric(df["close"], errors="coerce").to_numpy(),
                     index=pd.to_datetime(df["open_time"], unit="ms"))


def funding_from_premium(month: pd.Period) -> pd.DataFrame:
    """Funding 8h odtworzony z indeksu premii (wzór Binance; BTCUSDT nalicza co 8 h: 00, 08, 16 UTC)."""
    yesterday = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    days = pd.date_range(month.start_time.normalize() - pd.Timedelta(days=1),
                         min(month.end_time.normalize(), yesterday), freq="D")
    parts = [s for d in days if (s := _premium_day(d)) is not None]
    if not parts:
        return pd.DataFrame(columns=["date", "binance_funding_8h"])
    prem = pd.concat(parts).sort_index().dropna()
    prem = prem[~prem.index.duplicated()]
    rows = []
    for t in pd.date_range(month.start_time.normalize(), month.end_time.normalize() + pd.Timedelta(hours=16), freq="8h"):
        w = prem.loc[t - pd.Timedelta(hours=8): t - pd.Timedelta(minutes=1)]
        if len(w) < 400:                           # okno niepełne (np. brak pliku z dnia naliczenia)
            continue
        wts = np.arange(1, len(w) + 1)
        p = float((w.to_numpy() * wts).sum() / wts.sum())
        rows.append({"t": t, "rate": p + float(np.clip(0.0001 - p, -0.0005, 0.0005))})
    if not rows:
        return pd.DataFrame(columns=["date", "binance_funding_8h"])
    df = pd.DataFrame(rows)
    df = df[df["t"].dt.to_period("M") == month]
    out = df.groupby(df["t"].dt.normalize())["rate"].mean().rename("binance_funding_8h")
    out.index.name = "date"
    print(f"Binance funding {month}: {len(out)} dni odtworzone z indeksu premii (API niedostępne)")
    return out.reset_index()


def _cached(kind: str, month: pd.Period, fetch) -> pd.DataFrame:
    path = os.path.join(CACHE, kind, f"{month}.parquet")
    current = pd.Period(date.today(), freq="M")
    if os.path.exists(path) and month < current:
        df = pd.read_parquet(path)
        # poprzedni miesiąc zapisany jeszcze w jego trakcie (bez ostatnich dni) - pobieramy raz jeszcze
        complete = not df.empty and pd.to_datetime(df["date"]).max() >= month.end_time.normalize()
        if complete or month < current - 1:
            return df
    df = fetch(month)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    df.to_parquet(path, index=False)
    return df


def _metrics_month(month: pd.Period) -> pd.DataFrame:
    end = min(month.end_time.normalize(), pd.Timestamp.today().normalize() - pd.Timedelta(days=1))
    rows = [r for d in pd.date_range(month.start_time, end, freq="D") if (r := metrics_day(d))]
    df = pd.DataFrame(rows)
    if not df.empty:
        print(f"Binance metrics {month}: {len(df)} dni")
    return df


def fetch_binance_futures() -> pd.DataFrame:
    this_month = pd.Period(date.today(), freq="M")
    metrics = pd.concat([_cached("metrics", m, _metrics_month)
                         for m in pd.period_range(METRICS_START, this_month, freq="M")], ignore_index=True)
    funding = pd.concat([_cached("funding", m, funding_month)
                         for m in pd.period_range(FUNDING_START, this_month, freq="M")], ignore_index=True)
    print(f"Binance funding: {len(funding)} dni")
    for df in (metrics, funding):
        df["date"] = pd.to_datetime(df["date"])
    df = funding.merge(metrics, on="date", how="outer").sort_values("date")
    df["whale_crowd_gap"] = np.log(df["top_pos_ls"]) - np.log(df["all_acc_ls"])
    df["oi_chg1_pct"] = 100 * df["oi_btc"].pct_change(fill_method=None)
    return df.reset_index(drop=True)


def main() -> None:
    df = fetch_binance_futures()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")


if __name__ == "__main__":
    main()
