"""Uwaga na X: dzienne wzmianki $BTC (zbiór Kaggle, licencja CC BY 4.0) - miara uwagi 2024-2026.

Źródło: marcobennettttt/x-twitter-cashtag-mentions-2024-2026 - dzienne statystyki ok. 8,3 tys. tickerów
(liczba tweetów, autorów, polubień, podań dalej, odpowiedzi, cytatów, wyświetleń) z ok. 39 mln tweetów
z okresu 01.2024-04.2026. Używamy tylko zagregowanych statystyk dziennych (bez treści tweetów; skryptu
hydrate.py ze zbioru nie używamy - pobiera treść przez zewnętrzny serwis scrapujący).

Uwaga metodologiczna: zbiór łączy kilka sposobów zbierania (wyszukiwanie cashtagów, słów kluczowych,
odpowiedzi i cytaty), które startowały w różnych dniach (summary.json), więc surowa liczba tweetów
skacze przy zmianach sposobu zbierania. Dlatego główną miarą jest UDZIAŁ $BTC we wszystkich wzmiankach
tickerów danego dnia (x_btc_share) - odporny na zmiany całkowitej liczby zebranych tweetów.
Atrybucja (CC BY 4.0): "X (Twitter) Cashtag Mentions 2024-2026", Kaggle, użytkownik marcobennettttt.

Pobranie: kaggle datasets download -d marcobennettttt/x-twitter-cashtag-mentions-2024-2026
          -f daily_ticker_stats.parquet -p data/raw/text/kaggle/cashtags
Uruchomienie z katalogu głównego repo: python -m src.text.x_cashtags
Wynik: data/raw/sentiment/x_cashtag_btc_daily.parquet
"""
import os

import numpy as np
import pandas as pd

SRC = os.path.join("data", "raw", "text", "kaggle", "cashtags", "daily_ticker_stats.parquet")
OUT = os.path.join("data", "raw", "sentiment", "x_cashtag_btc_daily.parquet")


def build() -> pd.DataFrame:
    d = pd.read_parquet(SRC)
    d["date"] = pd.to_datetime(d["date"])
    tot = d.groupby("date")[["tweets", "unique_authors"]].sum()
    b = d[d["ticker"].str.upper() == "BTC"].set_index("date").sort_index()
    out = pd.DataFrame({
        "x_btc_tweets": b["tweets"],
        "x_btc_authors": b["unique_authors"],
        "x_btc_share": b["tweets"] / tot["tweets"].reindex(b.index),
        "x_btc_author_share": b["unique_authors"] / tot["unique_authors"].reindex(b.index),
        "x_btc_engagement": (b["likes"] + b["retweets"] + b["replies"] + b["quotes"]) / b["tweets"],
        "x_btc_log_impressions": np.log1p(b["impressions"]),
    })
    full = pd.date_range(out.index.min(), out.index.max())
    out = out.reindex(full).rename_axis("date").reset_index()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    out.to_parquet(OUT, index=False)
    return out


if __name__ == "__main__":
    o = build()
    print(f"Zapisano {OUT}: {o['x_btc_tweets'].notna().sum()} dni ({o['date'].min():%Y-%m-%d} - {o['date'].max():%Y-%m-%d})")
    print(o.describe().T[["mean", "min", "max"]].round(4).to_string())
