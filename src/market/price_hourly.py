"""Godzinowa cena BTC/USDT z Binance (przez CryptoDataDownload), od 2017-08.

To samo źródło co w src/hourly (dane drugiego zespołu), ale zapisywane osobno
w data/raw/market/, żeby nie ruszać ich plików i mieć dane aktualne do dziś.

Z godzinowych zwrotów liczymy dzienną zmienność zrealizowaną (realized
volatility) potrzebną w modelu HAR-RV.

Uruchomienie z katalogu głównego repo:
    python -m src.market.price_hourly
"""
import io
import os

import numpy as np
import pandas as pd
import requests

URL = "https://www.cryptodatadownload.com/cdd/Binance_BTCUSDT_1h.csv"
OUT_HOURLY = os.path.join("data", "raw", "market", "btc_price_hourly.parquet")
OUT_RV = os.path.join("data", "raw", "market", "btc_realized_vol_daily.parquet")
MIN_HOURS_PER_DAY = 20   # dni z większą luką w danych nie dostają RV


def fetch_hourly() -> pd.DataFrame:
    # requests zamiast pd.read_csv(URL): urllib na Windows nie widzi certyfikatu tej strony
    resp = requests.get(URL, timeout=180)
    resp.raise_for_status()
    df = pd.read_csv(io.StringIO(resp.text), skiprows=1)   # pierwszy wiersz to opis źródła
    df = df.rename(columns={
        "Date": "ts", "Open": "open", "High": "high", "Low": "low", "Close": "close",
        "Volume BTC": "volume_btc", "Volume USDT": "volume_usdt", "tradecount": "trades",
    })
    df["ts"] = pd.to_datetime(df["ts"], format="mixed")
    cols = ["ts", "open", "high", "low", "close", "volume_btc", "volume_usdt", "trades"]
    return df[cols].drop_duplicates("ts").sort_values("ts").reset_index(drop=True)


def realized_volatility(hourly: pd.DataFrame) -> pd.DataFrame:
    """Dzienna zmienność zrealizowana: pierwiastek z sumy kwadratów godzinowych log-zwrotów."""
    h = hourly.set_index("ts")["close"]
    # zwroty tylko między kolejnymi godzinami, żeby luka w danych nie dała sztucznego skoku
    ret = np.log(h).diff()
    ret[h.index.to_series().diff() != pd.Timedelta(hours=1)] = np.nan
    daily = ret.groupby(ret.index.normalize()).agg(
        rv=lambda r: np.sqrt((r.dropna() ** 2).sum()),
        hours=lambda r: r.notna().sum(),
    )
    daily.loc[daily["hours"] < MIN_HOURS_PER_DAY, "rv"] = np.nan
    daily.index.name = "date"
    return daily.reset_index()


def main() -> None:
    hourly = fetch_hourly()
    os.makedirs(os.path.dirname(OUT_HOURLY), exist_ok=True)
    hourly.to_parquet(OUT_HOURLY, index=False)

    expected = pd.date_range(hourly["ts"].min(), hourly["ts"].max(), freq="h")
    missing = expected.difference(hourly["ts"])
    print(f"Zapisano {len(hourly)} godzin ({hourly['ts'].min()} - {hourly['ts'].max()}) -> {OUT_HOURLY}")
    print(f"Brakujące godziny: {len(missing)} ({100 * len(missing) / len(expected):.2f}%)")

    rv = realized_volatility(hourly)
    rv.to_parquet(OUT_RV, index=False)
    print(f"Zmienność zrealizowana: {rv['rv'].notna().sum()} dni z RV, "
          f"{rv['rv'].isna().sum()} dni pominiętych (mniej niż {MIN_HOURS_PER_DAY} h danych) -> {OUT_RV}")


if __name__ == "__main__":
    main()
