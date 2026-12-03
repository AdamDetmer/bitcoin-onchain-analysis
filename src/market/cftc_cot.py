"""Pozycje instytucji na kontraktach BTC na CME z raportów CFTC (Traders in Financial Futures).

Raport tygodniowy, od 04.2018, oficjalne dane rządowe USA (publicreporting.cftc.gov).
Grupy traderów:
- asset managers (fundusze, zarządzający aktywami) - "instytucje" w sensie pracy,
- leveraged funds (fundusze hedgingowe, CTA) - gracze lewarowani,
- dealers (banki, animatorzy rynku), other reportables, nonreportables (mali gracze).

Uwaga na przeciek informacji z przyszłości: raport opisuje stan na wtorek, ale
publikowany jest w piątek. Dlatego w danych dziennych wartość pojawia się
dopiero od dnia publikacji (wtorek + 3 dni) i jest przenoszona do następnego raportu.

Uruchomienie z katalogu głównego repo:
    python -m src.market.cftc_cot
"""
import os

import pandas as pd
import requests

API = "https://publicreporting.cftc.gov/resource/gpe5-46if.json"
CONTRACT = "133741"           # BITCOIN - CHICAGO MERCANTILE EXCHANGE (5 BTC)
OUT_WEEKLY = os.path.join("data", "raw", "market", "cftc_cot_weekly.parquet")
OUT_DAILY = os.path.join("data", "raw", "market", "cftc_cot_daily.parquet")
PUBLICATION_LAG_DAYS = 3      # stan z wtorku, publikacja w piątek

FIELDS = {
    "open_interest_all": "cot_open_interest",
    "asset_mgr_positions_long": "cot_assetmgr_long",
    "asset_mgr_positions_short": "cot_assetmgr_short",
    "lev_money_positions_long": "cot_levfund_long",
    "lev_money_positions_short": "cot_levfund_short",
    "dealer_positions_long_all": "cot_dealer_long",
    "dealer_positions_short_all": "cot_dealer_short",
    "nonrept_positions_long_all": "cot_small_long",
    "nonrept_positions_short_all": "cot_small_short",
}


def fetch_cot() -> pd.DataFrame:
    resp = requests.get(API, params={
        "$where": f"cftc_contract_market_code='{CONTRACT}'",
        "$select": ",".join(["report_date_as_yyyy_mm_dd"] + list(FIELDS)),
        "$order": "report_date_as_yyyy_mm_dd", "$limit": 5000,
    }, timeout=120)
    resp.raise_for_status()
    df = pd.DataFrame(resp.json()).rename(columns=FIELDS)
    df["report_date"] = pd.to_datetime(df["report_date_as_yyyy_mm_dd"]).dt.normalize()
    df = df.drop(columns="report_date_as_yyyy_mm_dd")
    for col in FIELDS.values():
        df[col] = pd.to_numeric(df[col], errors="coerce")
    oi = df["cot_open_interest"]
    # pozycja netto grupy jako % wszystkich otwartych kontraktów
    for group in ("assetmgr", "levfund", "dealer", "small"):
        df[f"cot_{group}_net_pct"] = 100 * (df[f"cot_{group}_long"] - df[f"cot_{group}_short"]) / oi
    df["available_date"] = df["report_date"] + pd.Timedelta(days=PUBLICATION_LAG_DAYS)
    return df.sort_values("report_date").reset_index(drop=True)


def to_daily(weekly: pd.DataFrame) -> pd.DataFrame:
    """Dzienny szereg bez zaglądania w przyszłość: wartość od dnia publikacji do następnej."""
    cols = ["cot_open_interest"] + [c for c in weekly.columns if c.endswith("_net_pct")]
    w = weekly.set_index("available_date")[cols]
    days = pd.date_range(w.index.min(), pd.Timestamp.today().normalize(), freq="D")
    daily = w.reindex(days).ffill()
    daily.index.name = "date"
    return daily.reset_index()


def main() -> None:
    weekly = fetch_cot()
    os.makedirs(os.path.dirname(OUT_WEEKLY), exist_ok=True)
    weekly.to_parquet(OUT_WEEKLY, index=False)
    daily = to_daily(weekly)
    daily.to_parquet(OUT_DAILY, index=False)
    print(f"CFTC: {len(weekly)} raportów ({weekly['report_date'].min():%Y-%m-%d} - "
          f"{weekly['report_date'].max():%Y-%m-%d}) -> {OUT_WEEKLY}")
    print(f"Wersja dzienna (od dnia publikacji): {len(daily)} dni -> {OUT_DAILY}")


if __name__ == "__main__":
    main()
