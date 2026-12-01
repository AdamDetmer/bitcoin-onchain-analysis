"""Ton i uwaga newsów o Bitcoinie z surowych dziennych plików GDELT GKG 1.0 (od 2013-04 do dziś).

Główne źródło newsów w pracy: jeden spójny szereg 2013-2026 liczony jedną metodą.
DOC API (src/text/gdelt.py) blokuje nasze zapytania limitem, a do tego zaczyna
się dopiero w 2017 roku, więc zostaje tylko jako ewentualne porównanie.

Artykuł liczy się jako "o Bitcoinie", gdy "bitcoin" pada w wykrytych
organizacjach, tematach albo w adresie URL (GKG 1.0 nie ma pełnego tekstu).
Pokrycie GDELT zmienia się w czasie (od ok. 10 tys. do ponad 200 tys. artykułów
dziennie), dlatego obok liczby artykułów liczymy też udział BTC we wszystkich
newsach danego dnia (gkg1_attention).

Każdy plik dzienny (3-80 MB) jest pobierany do pamięci, filtrowany i
odrzucany; zostaje tylko jeden wiersz wyniku na dzień w cache, więc
przerwane pobieranie wznawia się od brakujących dni. Można uruchomić kilka
procesów na rozłącznych zakresach dat naraz.

Uruchomienie z katalogu głównego repo (2013-04 - dziś: ok. 100 GB transferu, ok. doby):
    python -m src.text.gdelt_gkg1
    python -m src.text.gdelt_gkg1 --start 2014-01-01 --end 2014-01-31
"""
import argparse
import io
import json
import os
import time
import zipfile
from datetime import date, timedelta

import pandas as pd
import requests

URL = "http://data.gdeltproject.org/gkg/{day}.gkg.csv.zip"
CACHE_DIR = os.path.join("data", "raw", "sentiment", "gkg1_cache")
OUT_PATH = os.path.join("data", "raw", "sentiment", "gdelt_gkg1_daily.parquet")
KEYWORD = "bitcoin"
PAUSE_S = 1.0

# kolumny GKG 1.0
NUMARTS, THEMES, ORGS, TONE, URLS = 1, 3, 6, 7, 10


def _download_day(day: pd.Timestamp) -> str | None:
    """Treść pliku dziennego albo None, gdy pliku nie ma (404).
    Ponawia przy zerwanym połączeniu, urwanym transferze i uszkodzonym archiwum."""
    last_error = None
    for attempt in range(1, 7):
        try:
            resp = requests.get(URL.format(day=f"{day:%Y%m%d}"), timeout=300)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            with zipfile.ZipFile(io.BytesIO(resp.content)) as z:
                return z.read(z.namelist()[0]).decode("utf-8", errors="replace")
        except (requests.RequestException, zipfile.BadZipFile) as exc:
            last_error = exc
            print(f"  {day:%Y-%m-%d}: {type(exc).__name__}, ponawiam za {30 * attempt}s")
            time.sleep(30 * attempt)
    raise RuntimeError(f"GDELT {day:%Y-%m-%d}: nie udało się pobrać po 6 próbach ({last_error}) - "
                       "uruchom ponownie później, pobrane dni zostaną pominięte")


def process_day(day: pd.Timestamp) -> dict:
    raw = _download_day(day)
    if raw is None:
        return {"date": f"{day:%Y-%m-%d}", "missing_file": True}

    total = matched = 0
    tone_x_n = 0.0
    for line in raw.splitlines()[1:]:
        f = line.split("\t")
        if len(f) <= URLS:
            continue
        n = int(f[NUMARTS] or 0)
        total += n
        if KEYWORD in f[ORGS].lower() or KEYWORD in f[THEMES].lower() or KEYWORD in f[URLS].lower():
            matched += n
            tone_x_n += float(f[TONE].split(",")[0]) * n
    return {
        "date": f"{day:%Y-%m-%d}",
        "gkg1_articles": matched,
        "gkg1_total_articles": total,
        "gkg1_tone": tone_x_n / matched if matched else None,
    }


def fetch_gkg1(start: str, end: str) -> pd.DataFrame:
    os.makedirs(CACHE_DIR, exist_ok=True)
    for day in pd.date_range(start, end, freq="D"):
        path = os.path.join(CACHE_DIR, f"{day:%Y%m%d}.json")
        if os.path.exists(path):
            continue
        t0 = time.time()
        row = process_day(day)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(row, f)
        print(f"GKG1 {day:%Y-%m-%d}: {row.get('gkg1_articles', 'brak pliku')} artykułów o BTC ({time.time() - t0:.0f}s)")
        time.sleep(PAUSE_S)

    rows = []
    for name in sorted(os.listdir(CACHE_DIR)):
        with open(os.path.join(CACHE_DIR, name), encoding="utf-8") as f:
            rows.append(json.load(f))
    df = pd.DataFrame(rows)
    df = df[df.get("missing_file", pd.Series(False, index=df.index)).fillna(False) == False]  # noqa: E712
    df["date"] = pd.to_datetime(df["date"])
    df["gkg1_attention"] = df["gkg1_articles"] / df["gkg1_total_articles"].where(df["gkg1_total_articles"] > 0)
    cols = ["date", "gkg1_tone", "gkg1_articles", "gkg1_attention", "gkg1_total_articles"]
    return df[cols].sort_values("date").reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="GDELT GKG 1.0: ton i uwaga newsów o BTC")
    parser.add_argument("--start", default="2013-04-01")
    parser.add_argument("--end", default=f"{date.today() - timedelta(days=1):%Y-%m-%d}", help="domyślnie wczoraj")
    args = parser.parse_args()

    df = fetch_gkg1(args.start, args.end)
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")


if __name__ == "__main__":
    main()
