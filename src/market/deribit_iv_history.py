"""Rekonstrukcja zmienności implikowanej BTC sprzed startu DVOL (24.03.2021).

DVOL nie istniał przed 03.2021, ale archiwum Deribit (history.deribit.com)
udostępnia każdą historyczną transakcję opcją BTC razem z jej zmiennością
implikowaną (iv). Z transakcji liczymy dzienną zmienność implikowaną ATM na
30 dni:

1. bierzemy transakcje blisko ceny bieżącej (|ln(K/S)| <= 0.10) z terminami 7-90 dni,
2. dla każdego terminu: średnia iv ważona wolumenem,
3. interpolujemy wariancję całkowitą (iv^2 * T) liniowo do 30 dni.

Domyślny zakres sięga 2022-03, żeby rok wspólny z prawdziwym DVOL pozwolił
sprawdzić i skalibrować rekonstrukcję (calibrate()). DVOL liczony jest metodą
bez modelu (jak VIX, z uśmiechem zmienności), więc zwykle leży kilka punktów
nad zmiennością ATM - kalibracja liniowa to koryguje.

Surowe transakcje każdego dnia zapisujemy w cache (data/raw/market/deribit_trades/),
przerwane pobieranie wznawia się od brakującego dnia.

Uruchomienie z katalogu głównego repo (2017-2022: kilka godzin):
    python -m src.market.deribit_iv_history
    python -m src.market.deribit_iv_history --start 2018-06-01 --end 2018-06-07
"""
import argparse
import os
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import requests

API = "https://history.deribit.com/api/v2/public/get_last_trades_by_currency_and_time"
CACHE_DIR = os.path.join("data", "raw", "market", "deribit_trades")
OUT_PATH = os.path.join("data", "raw", "market", "deribit_iv30_reconstructed.parquet")
DVOL_PATH = os.path.join("data", "raw", "market", "deribit_dvol.parquet")
DAY_MS = 86_400_000
PAUSE_S = 0.3

MAX_ABS_LOG_MONEYNESS = 0.10
MIN_DAYS, MAX_DAYS, TARGET_DAYS = 7, 90, 30


def _get(params: dict) -> dict:
    for attempt in range(1, 8):
        try:
            resp = requests.get(API, params=params, timeout=60)
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as exc:
            print(f"  brak połączenia ({type(exc).__name__}), ponawiam za {30 * attempt}s")
            time.sleep(30 * attempt)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            time.sleep(10 * attempt)
            continue
        resp.raise_for_status()
        time.sleep(PAUSE_S)
        return resp.json()["result"]
    raise RuntimeError("Deribit history: przekroczony limit zapytań")


def fetch_day_trades(day: pd.Timestamp) -> pd.DataFrame:
    """Wszystkie transakcje opcjami BTC z jednego dnia (UTC), stronicowane po czasie."""
    start = int(day.replace(tzinfo=timezone.utc).timestamp() * 1000)
    end = start + DAY_MS - 1
    rows, seen = [], set()
    while True:
        res = _get({"currency": "BTC", "kind": "option", "start_timestamp": start,
                    "end_timestamp": end, "count": 1000, "sorting": "asc"})
        new = [t for t in res["trades"] if t["trade_id"] not in seen]
        rows.extend(new)
        seen.update(t["trade_id"] for t in new)
        if not res.get("has_more") or not new:
            break
        start = res["trades"][-1]["timestamp"]   # kolejna strona od ostatniego znacznika czasu
    cols = ["timestamp", "instrument_name", "iv", "index_price", "amount", "price"]
    return pd.DataFrame(rows, columns=["trade_id"] + cols)[cols]


def parse_instruments(trades: pd.DataFrame) -> pd.DataFrame:
    """BTC-31MAR17-700-P -> termin wygaśnięcia (08:00 UTC), cena wykonania, typ."""
    parts = trades["instrument_name"].str.split("-", expand=True)
    out = trades.copy()
    out["expiry"] = pd.to_datetime(parts[1], format="%d%b%y") + pd.Timedelta(hours=8)
    out["strike"] = parts[2].astype(float)
    out["type"] = parts[3]
    out["ts"] = pd.to_datetime(out["timestamp"], unit="ms")
    out["days"] = (out["expiry"] - out["ts"]).dt.total_seconds() / 86400
    out["log_m"] = np.log(out["strike"] / out["index_price"])
    return out


def iv30_atm(trades: pd.DataFrame) -> dict:
    """Zmienność implikowana ATM na 30 dni z transakcji jednego dnia."""
    if trades.empty:
        return {"iv30_atm": np.nan, "atm_trades": 0, "expiries": 0}
    t = parse_instruments(trades)
    t = t[(t["log_m"].abs() <= MAX_ABS_LOG_MONEYNESS) & t["days"].between(MIN_DAYS, MAX_DAYS)
          & t["iv"].between(5, 400)]
    if t.empty:
        return {"iv30_atm": np.nan, "atm_trades": 0, "expiries": 0}
    by_exp = t.groupby("expiry").apply(
        lambda g: pd.Series({"iv": np.average(g["iv"], weights=g["amount"]), "days": g["days"].mean()}),
        include_groups=False,
    ).sort_values("days")
    days, iv = by_exp["days"].to_numpy(), by_exp["iv"].to_numpy() / 100
    if len(days) == 1 or TARGET_DAYS <= days[0]:
        v30 = iv[0] ** 2                       # brak terminu krótszego: najbliższy termin
    elif TARGET_DAYS >= days[-1]:
        v30 = iv[-1] ** 2
    else:                                      # liniowo w wariancji całkowitej iv^2 * T
        w = np.interp(TARGET_DAYS, days, iv ** 2 * days)
        v30 = w / TARGET_DAYS
    return {"iv30_atm": 100 * np.sqrt(v30), "atm_trades": int(len(t)), "expiries": int(len(by_exp))}


def fetch_history(start: str, end: str) -> pd.DataFrame:
    os.makedirs(CACHE_DIR, exist_ok=True)
    rows = []
    for day in pd.date_range(start, end, freq="D"):
        path = os.path.join(CACHE_DIR, f"{day:%Y-%m-%d}.parquet")
        if os.path.exists(path):
            trades = pd.read_parquet(path)
        else:
            t0 = time.time()
            trades = fetch_day_trades(day)
            trades.to_parquet(path, index=False)
            print(f"Deribit {day:%Y-%m-%d}: {len(trades)} transakcji ({time.time() - t0:.0f}s)")
        rows.append({"date": day, "option_trades": len(trades), **iv30_atm(trades)})
    return pd.DataFrame(rows)


def calibrate(rec: pd.DataFrame) -> pd.DataFrame:
    """Porównanie z prawdziwym DVOL w okresie wspólnym + kalibracja liniowa DVOL ~ a + b * iv30_atm."""
    if not os.path.exists(DVOL_PATH):
        return rec
    dvol = pd.read_parquet(DVOL_PATH)[["date", "dvol_close"]]
    both = rec.merge(dvol, on="date").dropna(subset=["iv30_atm", "dvol_close"])
    if len(both) < 60:
        print("Za mało dni wspólnych z DVOL do kalibracji.")
        return rec
    b, a = np.polyfit(both["iv30_atm"], both["dvol_close"], 1)
    pred = a + b * both["iv30_atm"]
    rmse = np.sqrt(np.mean((both["dvol_close"] - pred) ** 2))
    print(f"\nOkres wspólny z DVOL: {len(both)} dni")
    print(f"  korelacja Pearsona: {both['iv30_atm'].corr(both['dvol_close']):.3f}, "
          f"Spearmana: {both['iv30_atm'].corr(both['dvol_close'], method='spearman'):.3f}")
    print(f"  kalibracja: DVOL = {a:.2f} + {b:.3f} * iv30_atm, błąd (RMSE) = {rmse:.2f} pkt")
    rec = rec.copy()
    rec["dvol_reconstructed"] = a + b * rec["iv30_atm"]
    return rec


def main() -> None:
    parser = argparse.ArgumentParser(description="Rekonstrukcja zmienności implikowanej sprzed DVOL")
    parser.add_argument("--start", default="2017-01-01")
    parser.add_argument("--end", default="2022-03-31", help="do 2022-03 = rok wspólny z DVOL do kalibracji")
    args = parser.parse_args()

    rec = calibrate(fetch_history(args.start, args.end))
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    rec.to_parquet(OUT_PATH, index=False)
    ok = rec["iv30_atm"].notna()
    print(f"Zapisano {len(rec)} dni, z wynikiem: {ok.sum()} -> {OUT_PATH}")


if __name__ == "__main__":
    main()
