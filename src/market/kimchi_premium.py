"""Kimchi premium: o ile drożej za BTC płacą inwestorzy w Korei Płd. (Upbit, KRW), od 10.2017.

Korea to jeden z największych rynków detalicznych krypto, z ograniczonym
przepływem kapitału za granicę - w okresach euforii BTC na koreańskich giełdach
jest wyraźnie droższy niż na świecie (w styczniu 2018 premia sięgała kilkudziesięciu %).
To miara azjatyckiego entuzjazmu detalicznego do porównania z sentymentem zachodnim.

premia = cena Upbit (KRW) / (kurs USD/KRW * cena BTC w USD) - 1

- Upbit: dzienne świece KRW-BTC (doba UTC), publiczne API,
- kurs USD/KRW: FRED (DEXKOUS, Rezerwa Federalna), dni robocze, przenoszony na weekendy,
- cena BTC w USD: Yahoo Finance (src/market/price.py), zamknięcie doby UTC.

Wymaga wcześniej: python -m src.market.price
Uruchomienie z katalogu głównego repo:
    python -m src.market.kimchi_premium
"""
import io
import os
import time

import pandas as pd
import requests

UPBIT = "https://api.upbit.com/v1/candles/days"
FRED = "https://fred.stlouisfed.org/graph/fredgraph.csv"
PRICE_PATH = os.path.join("data", "raw", "market", "btc_price_daily.parquet")
OUT_PATH = os.path.join("data", "raw", "market", "kimchi_premium_daily.parquet")


def fetch_upbit(start: str = "2017-09-25") -> pd.DataFrame:
    """Dzienne świece KRW-BTC, stronicowane wstecz po 200 dni."""
    rows, to = [], None
    while True:
        params = {"market": "KRW-BTC", "count": 200}
        if to:
            params["to"] = to
        for attempt in range(1, 6):
            try:
                resp = requests.get(UPBIT, params=params, timeout=60)
                if resp.status_code != 429:
                    break
            except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                pass
            time.sleep(5 * attempt)
        resp.raise_for_status()
        batch = resp.json()
        if not batch:
            break
        rows.extend(batch)
        oldest = batch[-1]["candle_date_time_utc"]
        if oldest <= start or len(batch) < 200:
            break
        to = oldest.replace("T", " ")
        time.sleep(0.3)
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["candle_date_time_utc"]).dt.normalize()
    df = df.rename(columns={"trade_price": "upbit_close_krw", "candle_acc_trade_volume": "upbit_volume_btc"})
    return df[["date", "upbit_close_krw", "upbit_volume_btc"]].drop_duplicates("date").sort_values("date")


def fetch_usdkrw() -> pd.Series:
    resp = requests.get(FRED, params={"id": "DEXKOUS"}, timeout=60)
    resp.raise_for_status()
    fx = pd.read_csv(io.StringIO(resp.text), parse_dates=["observation_date"], na_values=".")
    s = fx.set_index("observation_date")["DEXKOUS"].dropna()
    days = pd.date_range(s.index.min(), pd.Timestamp.today().normalize(), freq="D")
    return s.reindex(days).ffill().rename("usd_krw")      # weekendy i święta: ostatni znany kurs


def main() -> None:
    if not os.path.exists(PRICE_PATH):
        raise FileNotFoundError(f"Brak {PRICE_PATH} - uruchom najpierw: python -m src.market.price")
    upbit = fetch_upbit()
    fx = fetch_usdkrw()
    usd = pd.read_parquet(PRICE_PATH)[["date", "price"]]
    df = upbit.merge(usd, on="date").merge(fx, left_on="date", right_index=True)
    df["kimchi_premium_pct"] = 100 * (df["upbit_close_krw"] / (df["usd_krw"] * df["price"]) - 1)
    df = df[["date", "kimchi_premium_pct", "upbit_volume_btc", "usd_krw"]]
    df.to_parquet(OUT_PATH, index=False)
    top = df.loc[df["kimchi_premium_pct"].idxmax()]
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")
    print(f"Mediana premii {df['kimchi_premium_pct'].median():+.2f}%, maksimum {top['kimchi_premium_pct']:+.1f}% "
          f"({top['date']:%Y-%m-%d})")


if __name__ == "__main__":
    main()
