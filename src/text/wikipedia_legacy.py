"""Odsłony Wikipedii sprzed 07.2015 ze starych zrzutów pagecounts-ez (Wikimedia).

Nowe API (src/text/wikipedia.py) zaczyna się 2015-07-01 i liczy tylko ludzi.
Stare zrzuty liczą wszystkie żądania, razem z botami, więc poziomy obu
szeregów się różnią. Domyślny zakres sięga do 2016-06: rok wspólny z nowym
API służy do skalibrowania starego szeregu (współczynnik w calibrate()).

Każdy plik miesięczny ma ok. 5 GB (bz2). Jest strumieniowany i filtrowany w
locie - na dysk trafia tylko kilka wierszy na miesiąc, więc potrzeba łącza,
a nie miejsca. Przerwane pobieranie wznawia się od brakujących miesięcy.

Uruchomienie z katalogu głównego repo (2012-01 - 2016-06: ok. 270 GB transferu, kilka nocy):
    python -m src.text.wikipedia_legacy
    python -m src.text.wikipedia_legacy --start 2013-01 --end 2013-03
"""
import argparse
import bz2
import os
import re
import time

import pandas as pd
import requests

URL = "https://dumps.wikimedia.org/other/pagecounts-ez/merged/pagecounts-{month}-views-ge-5.bz2"
# Wikimedia wymaga opisowego User-Agent (https://w.wiki/4wJS)
HEADERS = {"User-Agent": "bitcoin-onchain-analysis/0.1 (master thesis research; python-requests)"}
CACHE_DIR = os.path.join("data", "raw", "sentiment", "wiki_legacy_cache")
OUT_PATH = os.path.join("data", "raw", "sentiment", "wikipedia_legacy_daily.parquet")
NEW_API_PATH = os.path.join("data", "raw", "sentiment", "wikipedia_pageviews.parquet")

# (projekt w zrzucie, tytuł) -> nazwa kolumny zgodna z src/text/wikipedia.py
ARTICLES = {
    ("en.z", "Bitcoin"): "wiki_en_bitcoin",
    ("en.z", "Cryptocurrency"): "wiki_en_cryptocurrency",
    ("en.z", "Satoshi_Nakamoto"): "wiki_en_satoshi_nakamoto",
    ("en.z", "Blockchain"): "wiki_en_blockchain",
    ("pl.z", "Bitcoin"): "wiki_pl_bitcoin",
}
HOUR = re.compile(r"([A-X])(\d+|\?)")


def decode_hourly(encoded: str) -> dict[int, float | None]:
    """Licznik dzienny z kodu godzinowego: dzień = litera od 'A' (1. dzień miesiąca),
    potem pary (godzina A-X, liczba), np. 'DW3,PL3,' = dzień 4 godz. 22 -> 3, dzień 16 godz. 11 -> 3.

    'Q?' = brak danych dla godziny: jak Wikimedia uzupełniamy ją średnią godzinową z tego dnia.
    '*?' po literze dnia = brak całego dnia: zwracamy None zamiast zera.
    """
    daily: dict[int, float | None] = {}
    for token in filter(None, encoded.split(",")):
        day = ord(token[0]) - ord("A") + 1
        if token[1:].startswith("*"):
            daily[day] = None
            continue
        pairs = HOUR.findall(token[1:])
        observed = sum(int(c) for _, c in pairs if c != "?")
        missing = sum(1 for _, c in pairs if c == "?")
        daily[day] = observed * 24 / (24 - missing) if missing < 24 else None
    return daily


def _stream_lines(url: str):
    """Strumieniuje wieloczęściowy plik bz2 i zwraca kolejne linie."""
    with requests.get(url, headers=HEADERS, stream=True, timeout=120) as resp:
        resp.raise_for_status()
        dec, tail = bz2.BZ2Decompressor(), b""
        for chunk in resp.iter_content(4 << 20):
            while chunk:
                data = dec.decompress(chunk)
                chunk = b""
                if dec.eof:                      # plik składa się z wielu strumieni bz2
                    chunk = dec.unused_data
                    dec = bz2.BZ2Decompressor()
                lines = (tail + data).split(b"\n")
                tail = lines.pop()
                yield from lines
        if tail:
            yield tail


def fetch_month(month: pd.Period) -> pd.DataFrame:
    wanted = {(p, t.encode()): col for (p, t), col in ARTICLES.items()}
    found: dict[str, dict[int, int]] = {}
    checks = []
    for line in _stream_lines(URL.format(month=f"{month:%Y-%m}")):
        parts = line.split(b" ")
        if len(parts) != 4:
            continue
        key = (parts[0].decode("ascii", "replace").lower(), parts[1])
        col = wanted.get(key)
        if col is None:
            continue
        daily = decode_hourly(parts[3].decode("ascii", "replace"))
        found[col] = daily
        checks.append((col, int(parts[2]), sum(v for v in daily.values() if v is not None)))

    for col, total, decoded in checks:
        if abs(total - decoded) > 0.02 * total:   # drobne różnice to zaokrąglenia przy uzupełnianiu braków
            print(f"  uwaga: {col} suma miesięczna {total} vs suma dni {decoded:.0f}")

    days = pd.date_range(month.start_time, month.end_time.normalize(), freq="D")
    df = pd.DataFrame({"date": days})
    for col in ARTICLES.values():
        series = found.get(col, {})
        df[col] = [series.get(d.day, 0) for d in days]   # brak wiersza = mniej niż 5 odsłon w miesiącu
    return df


def fetch_legacy(start: str, end: str) -> pd.DataFrame:
    os.makedirs(CACHE_DIR, exist_ok=True)
    for month in pd.period_range(start, end, freq="M"):
        path = os.path.join(CACHE_DIR, f"{month}.parquet")
        if os.path.exists(path):
            continue
        t0 = time.time()
        df = fetch_month(month)
        df.to_parquet(path, index=False)
        print(f"Wikipedia (stare zrzuty) {month}: Bitcoin EN = {df['wiki_en_bitcoin'].sum():,} odsłon ({(time.time() - t0) / 60:.0f} min)")
    files = sorted(os.listdir(CACHE_DIR))
    return pd.concat((pd.read_parquet(os.path.join(CACHE_DIR, f)) for f in files), ignore_index=True)


def calibrate(legacy: pd.DataFrame) -> pd.DataFrame:
    """Mediana ilorazu nowe/stare w okresie wspólnym, osobno dla każdego artykułu.
    Mnożąc stary szereg przez ten współczynnik dostajemy przybliżony poziom 'bez botów'."""
    if not os.path.exists(NEW_API_PATH):
        return pd.DataFrame()
    new = pd.read_parquet(NEW_API_PATH)
    both = legacy.merge(new, on="date", suffixes=("_old", "_new"))
    rows = []
    for col in ARTICLES.values():
        ratio = (both[f"{col}_new"] / both[f"{col}_old"].where(both[f"{col}_old"] > 0)).dropna()
        corr = both[[f"{col}_old", f"{col}_new"]].corr(method="spearman").iloc[0, 1]
        rows.append({"kolumna": col, "dni_wspolne": len(ratio),
                     "wspolczynnik": round(ratio.median(), 3), "korelacja_spearmana": round(corr, 3)})
    return pd.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Stare odsłony Wikipedii (pagecounts-ez)")
    parser.add_argument("--start", default="2012-01", help="pierwszy miesiąc, RRRR-MM")
    parser.add_argument("--end", default="2016-06", help="do 2016-06 = rok wspólny z nowym API")
    args = parser.parse_args()

    df = fetch_legacy(args.start, args.end)
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")
    cal = calibrate(df)
    if not cal.empty:
        print("\nKalibracja do nowego API (okres wspólny):")
        print(cal.to_string(index=False))


if __name__ == "__main__":
    main()
