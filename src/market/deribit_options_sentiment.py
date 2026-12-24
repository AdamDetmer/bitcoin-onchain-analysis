"""Strach i chciwość na rynku opcji BTC (Deribit, od 2017) - z historycznych transakcji.

Korzysta z tego samego cache transakcji co rekonstrukcja DVOL (deribit_iv_history.py)
i dociąga brakujące dni aż do wczoraj. Dzienne miary:
- pc_ratio_amount   - wolumen putów / wolumen callów (w BTC); > 1 = przewaga zabezpieczeń,
- pc_ratio_premium  - to samo w wartości premii (USD), mniej wrażliwe na tanie, dalekie opcje,
- skew_25d          - zmienność implikowana putów 25-delta minus callów 25-delta
                      (terminy 14-60 dni), w punktach; > 0 = rynek płaci za ochronę przed spadkiem,
- iv_put_25d, iv_call_25d - składowe skośności,
- option_volume_btc - łączny wolumen opcji (uwaga instytucji/profesjonalistów).

Delta liczona wzorem Blacka-Scholesa z iv i ceny indeksu z chwili transakcji (r = 0).

Uruchomienie z katalogu głównego repo (dociągnięcie 2022-2026: ok. 6-7 godzin):
    python -m src.market.deribit_options_sentiment
    python -m src.market.deribit_options_sentiment --offline   # tylko z cache, bez pobierania
    python -m src.market.deribit_options_sentiment --recent    # tylko brakujące dni (prognozy na żywo)
"""
import argparse
import os
import time

import numpy as np
import pandas as pd
from scipy.stats import norm

from src.market.deribit_iv_history import CACHE_DIR, fetch_day_trades, parse_instruments

OUT_PATH = os.path.join("data", "raw", "market", "deribit_options_sentiment.parquet")
START = "2017-01-01"
SKEW_DAYS = (14, 60)
DELTA_BAND = (0.15, 0.35)          # wokół 25 delta
MIN_SKEW_TRADES = 5


def daily_measures(trades: pd.DataFrame) -> dict:
    out = {"option_trades": len(trades), "option_volume_btc": np.nan, "pc_ratio_amount": np.nan,
           "pc_ratio_premium": np.nan, "iv_put_25d": np.nan, "iv_call_25d": np.nan, "skew_25d": np.nan}
    if trades.empty:
        return out
    t = parse_instruments(trades)
    t = t[t["days"] > 0]
    t["premium_usd"] = t["price"] * t["index_price"] * t["amount"]      # cena opcji w BTC
    by_type = t.groupby("type")[["amount", "premium_usd"]].sum()
    out["option_volume_btc"] = float(t["amount"].sum())
    if {"P", "C"} <= set(by_type.index) and by_type.loc["C", "amount"] > 0:
        out["pc_ratio_amount"] = float(by_type.loc["P", "amount"] / by_type.loc["C", "amount"])
        out["pc_ratio_premium"] = float(by_type.loc["P", "premium_usd"] / by_type.loc["C", "premium_usd"])

    s = t[t["days"].between(*SKEW_DAYS) & t["iv"].between(5, 400)].copy()
    if s.empty:
        return out
    sigma, tau = s["iv"] / 100, s["days"] / 365
    d1 = (-s["log_m"] + 0.5 * sigma ** 2 * tau) / (sigma * np.sqrt(tau))
    s["abs_delta"] = np.where(s["type"] == "C", norm.cdf(d1), 1 - norm.cdf(d1))
    band = s[s["abs_delta"].between(*DELTA_BAND)]
    for typ, col in (("P", "iv_put_25d"), ("C", "iv_call_25d")):
        g = band[band["type"] == typ]
        if len(g) >= MIN_SKEW_TRADES:
            out[col] = float(np.average(g["iv"], weights=g["amount"]))
    out["skew_25d"] = out["iv_put_25d"] - out["iv_call_25d"]
    return out


def build(offline: bool) -> pd.DataFrame:
    os.makedirs(CACHE_DIR, exist_ok=True)
    end = pd.Timestamp.today().normalize() - pd.Timedelta(days=1)
    rows = []
    for day in pd.date_range(START, end, freq="D"):
        path = os.path.join(CACHE_DIR, f"{day:%Y-%m-%d}.parquet")
        if os.path.exists(path):
            trades = pd.read_parquet(path)
        elif offline:
            continue
        else:
            t0 = time.time()
            trades = fetch_day_trades(day)
            trades.to_parquet(path, index=False)
            print(f"Deribit {day:%Y-%m-%d}: {len(trades)} transakcji ({time.time() - t0:.0f}s)")
        rows.append({"date": day, **daily_measures(trades)})
    df = pd.DataFrame(rows)
    df["pc_ratio_log"] = np.log(df["pc_ratio_amount"])
    return df


def update_recent(days_back: int = 2) -> None:
    """Tryb na żywo (GitHub Actions): dopisuje brakujące dni do wczoraj (UTC) do istniejącego pliku miar,
    bez przeliczania historii. Transakcje z cache, jeśli jest (komputer), inaczej z API; zapis do cache
    tylko wtedy, gdy katalog cache istnieje (w Actions go nie ma - kilka GB)."""
    old = pd.read_parquet(OUT_PATH)
    old["date"] = pd.to_datetime(old["date"])
    yesterday = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    first = min(old["date"].max() + pd.Timedelta(days=1), yesterday - pd.Timedelta(days=days_back - 1))
    rows = []
    for day in pd.date_range(first, yesterday, freq="D"):
        path = os.path.join(CACHE_DIR, f"{day:%Y-%m-%d}.parquet")
        if os.path.exists(path) and day < yesterday:
            trades = pd.read_parquet(path)
        else:
            trades = fetch_day_trades(day)
            if os.path.isdir(CACHE_DIR):
                trades.to_parquet(path, index=False)
        rows.append({"date": day, **daily_measures(trades)})
    new = pd.DataFrame(rows)
    new["pc_ratio_log"] = np.log(new["pc_ratio_amount"])
    df = pd.concat([old[old["date"] < first], new], ignore_index=True).sort_values("date").reset_index(drop=True)
    df.to_parquet(OUT_PATH, index=False)
    print("Opcje Deribit (tryb na żywo): " + ", ".join(f"{r['date']:%Y-%m-%d} ({r['option_trades']} transakcji)"
                                                       for r in rows) + f" -> {OUT_PATH}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Put/call i skośność opcji BTC z transakcji Deribit")
    parser.add_argument("--offline", action="store_true", help="licz tylko z dni w cache")
    parser.add_argument("--recent", action="store_true", help="tylko brakujące dni do wczoraj")
    args = parser.parse_args()
    if args.recent:
        update_recent()
        return
    df = build(args.offline)
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}), "
          f"skośność dla {df['skew_25d'].notna().sum()} dni -> {OUT_PATH}")


if __name__ == "__main__":
    main()
