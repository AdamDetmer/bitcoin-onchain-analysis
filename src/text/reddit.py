"""Posty z Reddita z archiwum arctic_shift (https://arctic-shift.photon-reddit.com).

Pobieramy surowe posty (tytuł, treść, wynik, liczba komentarzy) do późniejszej
analizy sentymentu. Każdy miesiąc każdego subreddita to osobny plik w
data/raw/text/reddit/, więc przerwane pobieranie wznawia się od brakujących
miesięcy. Bieżący miesiąc jest zawsze pobierany od nowa.

Uruchomienie z katalogu głównego repo (pełna historia od 2012 trwa ok. doby lub dłużej):
    python -m src.text.reddit
    python -m src.text.reddit --subreddits Bitcoin --start 2024-01 --end 2024-03
"""
import argparse
import os
import time
from datetime import date, datetime, timezone

import pandas as pd
import requests

API = "https://arctic-shift.photon-reddit.com/api/posts/search"
OUT_DIR = os.path.join("data", "raw", "text", "reddit")
SUBREDDITS = ["Bitcoin", "CryptoCurrency", "BitcoinMarkets"]
FIELDS = "id,created_utc,subreddit,author,title,selftext,score,num_comments,link_flair_text"
PAUSE_S = 1.0           # grzecznie: ok. 1 zapytanie na sekundę
REMOVED = {"[deleted]", "[removed]"}


def _get(params: dict) -> list:
    for attempt in range(1, 8):
        try:
            resp = requests.get(API, params=params, timeout=90)
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as exc:
            print(f"  brak połączenia ({type(exc).__name__}), ponawiam za {30 * attempt}s")
            time.sleep(30 * attempt)
            continue
        # 422 zdarza się chwilowo przy obciążonym serwerze; to samo zapytanie zwykle przechodzi
        if resp.status_code in (422, 429) or resp.status_code >= 500:
            wait = int(resp.headers.get("x-ratelimit-reset", 0)) + 5 * attempt
            print(f"  arctic_shift {resp.status_code}: {resp.text[:120]!r}, czekam {wait}s")
            time.sleep(wait)
            continue
        resp.raise_for_status()
        time.sleep(PAUSE_S)
        payload = resp.json()
        if payload.get("error"):
            raise RuntimeError(f"arctic_shift: {payload['error']}")
        return payload.get("data") or []
    raise RuntimeError("arctic_shift nie odpowiada - spróbuj później.")


def fetch_month(subreddit: str, month: pd.Period) -> pd.DataFrame:
    """Wszystkie posty z miesiąca, stronicowane po created_utc."""
    after = int(month.start_time.replace(tzinfo=timezone.utc).timestamp())
    before = int((month + 1).start_time.replace(tzinfo=timezone.utc).timestamp())
    rows, seen = [], set()
    while True:
        batch = _get({
            "subreddit": subreddit, "after": after, "before": before,
            "limit": 100, "sort": "asc", "fields": FIELDS,
        })
        new = [r for r in batch if r["id"] not in seen]
        if not new:
            break
        rows.extend(new)
        seen.update(r["id"] for r in new)
        last = max(r["created_utc"] for r in new)
        # posty z tą samą sekundą co ostatni złapie kolejna strona (after jest wyłączne)
        after = last if len(batch) == 100 and last > after else last + 1
        if len(batch) < 100:
            break

    df = pd.DataFrame(rows, columns=FIELDS.split(","))
    df["created"] = pd.to_datetime(df["created_utc"], unit="s")
    df["text_removed"] = df["selftext"].isin(REMOVED)
    return df


def fetch_reddit(subreddits: list[str], start: str, end: str) -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    current = pd.Period(date.today(), freq="M")
    for sub in subreddits:
        for month in pd.period_range(start, end, freq="M"):
            path = os.path.join(OUT_DIR, f"{sub}_{month}.parquet")
            if os.path.exists(path) and month < current:
                continue
            t0 = time.time()
            df = fetch_month(sub, month)
            df.to_parquet(path, index=False)
            print(f"r/{sub} {month}: {len(df)} postów ({time.time() - t0:.0f}s)")


def load_reddit(subreddits: list[str] | None = None) -> pd.DataFrame:
    """Wczytuje wszystkie pobrane miesiące do jednej ramki."""
    files = sorted(f for f in os.listdir(OUT_DIR) if f.endswith(".parquet"))
    if subreddits:
        files = [f for f in files if f.rsplit("_", 1)[0] in subreddits]
    return pd.concat((pd.read_parquet(os.path.join(OUT_DIR, f)) for f in files), ignore_index=True)


def daily_activity(posts: pd.DataFrame) -> pd.DataFrame:
    """Dzienna aktywność per subreddit: liczba postów, autorów, suma wyników i komentarzy."""
    posts = posts.assign(date=posts["created"].dt.normalize())
    agg = posts.groupby(["date", "subreddit"]).agg(
        posts=("id", "size"),
        authors=("author", "nunique"),
        score_sum=("score", "sum"),
        comments_sum=("num_comments", "sum"),
    ).unstack("subreddit")
    agg.columns = [f"reddit_{sub.lower()}_{metric}" for metric, sub in agg.columns]
    return agg.fillna(0).reset_index()


def main() -> None:
    parser = argparse.ArgumentParser(description="Pobieranie postów z Reddita (arctic_shift)")
    parser.add_argument("--subreddits", nargs="+", default=SUBREDDITS)
    parser.add_argument("--start", default="2012-01", help="pierwszy miesiąc, RRRR-MM")
    parser.add_argument("--end", default=f"{datetime.now():%Y-%m}", help="ostatni miesiąc, RRRR-MM")
    args = parser.parse_args()
    fetch_reddit(args.subreddits, args.start, args.end)


if __name__ == "__main__":
    main()
