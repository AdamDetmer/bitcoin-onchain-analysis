"""Posty i komentarze o Bitcoinie z Hacker News (wyszukiwarka Algolia, darmowe API, od 2009).

Hacker News to społeczność techniczna (programiści, startupy) - grupa porównawcza
dla detalicznego Reddita: czy "technicy" reagują na rynek inaczej niż tłum?
Pobieramy historie (story) i komentarze zawierające słowo "bitcoin" (Algolia
dopasowuje też odmiany). Teksty trafiają do korpusu do analizy sentymentu.

Algolia zwraca maksymalnie 1000 wyników na zapytanie, więc pytamy dzień po dniu,
a dni z większą liczbą wyników dzielimy na krótsze okna. Cache miesięczny,
przerwane pobieranie wznawia się od brakującego miesiąca.

Uruchomienie z katalogu głównego repo (pełna historia: kilka godzin):
    python -m src.text.hackernews
    python -m src.text.hackernews --start 2017-12 --end 2017-12
"""
import argparse
import html
import os
import re
import time
from datetime import date, datetime, timezone

import pandas as pd
import requests

API = "https://hn.algolia.com/api/v1/search_by_date"
OUT_DIR = os.path.join("data", "raw", "text", "hackernews")
QUERY = "bitcoin"
MAX_HITS = 1000
PAUSE_S = 0.4            # limit Algolia: 10 000 zapytań na godzinę
TAG = re.compile(r"<[^>]+>")


def _get(params: dict) -> dict:
    for attempt in range(1, 8):
        try:
            resp = requests.get(API, params=params, timeout=60)
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
            time.sleep(30 * attempt)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            time.sleep(30 * attempt)
            continue
        resp.raise_for_status()
        time.sleep(PAUSE_S)
        return resp.json()
    raise RuntimeError("Hacker News (Algolia): przekroczony limit zapytań")


def _window(start: int, end: int) -> list[dict]:
    """Wszystkie wyniki z okna [start, end) w sekundach; dzieli okno, gdy wyników jest za dużo."""
    params = {"query": QUERY, "tags": "(story,comment)", "hitsPerPage": MAX_HITS,
              "numericFilters": f"created_at_i>={start},created_at_i<{end}"}
    res = _get(params)
    if res.get("nbHits", 0) >= MAX_HITS and end - start > 3600:
        mid = (start + end) // 2
        return _window(start, mid) + _window(mid, end)
    return res.get("hits", [])


def _clean(text: str | None) -> str:
    return re.sub(r"\s+", " ", html.unescape(TAG.sub(" ", text or ""))).strip()


def fetch_month(month: pd.Period) -> pd.DataFrame:
    rows = []
    for day in pd.date_range(month.start_time, month.end_time.normalize(), freq="D"):
        start = int(day.replace(tzinfo=timezone.utc).timestamp())
        for h in _window(start, start + 86400):
            is_story = "story" in h.get("_tags", [])
            rows.append({
                "id": h["objectID"],
                "created": pd.to_datetime(h["created_at_i"], unit="s"),
                "type": "story" if is_story else "comment",
                "author": h.get("author"),
                "title": h.get("title") or h.get("story_title"),
                "text": _clean(h.get("story_text") if is_story else h.get("comment_text")),
                "points": h.get("points"),
                "num_comments": h.get("num_comments"),
                "story_id": h.get("story_id"),
                "url": h.get("url"),
            })
    cols = ["id", "created", "type", "author", "title", "text", "points", "num_comments", "story_id", "url"]
    df = pd.DataFrame(rows, columns=cols).drop_duplicates("id")
    return _fix_types(df)


def _fix_types(df: pd.DataFrame) -> pd.DataFrame:
    """Stałe typy kolumn - także w pustych miesiącach, żeby pliki dało się bezpiecznie łączyć."""
    df["created"] = pd.to_datetime(df["created"])
    for col in ("points", "num_comments", "story_id"):
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    for col in ("id", "type", "author", "title", "text", "url"):
        df[col] = df[col].astype("string")
    return df


def fetch_hn(start: str, end: str) -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    current = pd.Period(date.today(), freq="M")
    for month in pd.period_range(start, end, freq="M"):
        path = os.path.join(OUT_DIR, f"{month}.parquet")
        if os.path.exists(path) and month < current:
            continue
        t0 = time.time()
        df = fetch_month(month)
        df.to_parquet(path, index=False)
        n_story = int((df["type"] == "story").sum())
        print(f"HN {month}: {n_story} historii, {len(df) - n_story} komentarzy ({time.time() - t0:.0f}s)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Hacker News: posty i komentarze o Bitcoinie")
    parser.add_argument("--start", default="2010-01", help="pierwszy miesiąc, RRRR-MM")
    parser.add_argument("--end", default=f"{datetime.now():%Y-%m}", help="ostatni miesiąc, RRRR-MM")
    args = parser.parse_args()
    fetch_hn(args.start, args.end)


if __name__ == "__main__":
    main()
