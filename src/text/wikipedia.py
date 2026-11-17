"""Uwaga detaliczna: dzienne odsłony artykułów Wikipedii (Wikimedia REST API, od 2015-07-01).

Liczymy tylko ruch ludzi (agent=user), bez botów i crawlerów.

Uruchomienie z katalogu głównego repo:
    python -m src.text.wikipedia
"""
import os
import time
from datetime import date, timedelta

import pandas as pd
import requests

API = "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article"
# Wikimedia wymaga opisowego User-Agent dla klientów API
HEADERS = {"User-Agent": "bitcoin-onchain-analysis/0.1 (master thesis research; python-requests)"}
OUT_PATH = os.path.join("data", "raw", "sentiment", "wikipedia_pageviews.parquet")

ARTICLES = {
    "en.wikipedia": ["Bitcoin", "Cryptocurrency", "Satoshi_Nakamoto", "Blockchain"],
    "pl.wikipedia": ["Bitcoin"],
}


def fetch_article(project: str, article: str, start: str, end: str) -> pd.DataFrame:
    url = f"{API}/{project}/all-access/user/{article}/daily/{start}/{end}"
    resp = requests.get(url, headers=HEADERS, timeout=60)
    if resp.status_code == 404:          # artykuł nie istniał w całym zakresie
        return pd.DataFrame(columns=["date", "views"])
    resp.raise_for_status()
    df = pd.DataFrame(resp.json()["items"])
    df["date"] = pd.to_datetime(df["timestamp"], format="%Y%m%d%H")
    return df[["date", "views"]]


def fetch_wikipedia(start: str = "20150701", end: str | None = None) -> pd.DataFrame:
    end = end or f"{date.today() - timedelta(days=1):%Y%m%d}"
    frames = []
    for project, articles in ARTICLES.items():
        lang = project.split(".")[0]
        for article in articles:
            df = fetch_article(project, article, start, end)
            col = f"wiki_{lang}_{article.lower()}"
            frames.append(df.set_index("date")["views"].rename(col))
            print(f"{col}: {len(df)} dni")
            time.sleep(0.5)
    return pd.concat(frames, axis=1).sort_index().reset_index()


def main() -> None:
    df = fetch_wikipedia()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni -> {OUT_PATH}")


if __name__ == "__main__":
    main()
