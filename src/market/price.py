"""Dzienna cena BTC-USD z Yahoo Finance, pełna historia (od 2014-09).

Uruchomienie z katalogu głównego repo:
    python -m src.market.price
"""
import os

import pandas as pd
import yfinance as yf

OUT_PATH = os.path.join("data", "raw", "market", "btc_price_daily.parquet")


def fetch_price(ticker: str = "BTC-USD") -> pd.DataFrame:
    df = yf.Ticker(ticker).history(period="max", auto_adjust=False).reset_index()
    df["date"] = pd.to_datetime(df["Date"]).dt.tz_localize(None).dt.normalize()
    df = df.rename(columns={"Open": "open", "High": "high", "Low": "low",
                            "Close": "price", "Volume": "total_volume"})
    return df[["date", "open", "high", "low", "price", "total_volume"]].sort_values("date").reset_index(drop=True)


def main() -> None:
    df = fetch_price()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")


if __name__ == "__main__":
    main()
