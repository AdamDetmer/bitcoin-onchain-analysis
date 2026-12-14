"""Tweety o Bitcoinie z dwóch zbiorów Kaggle (licencja CC0) - zamiennik danych z X/Twittera.

- alaix14/bitcoin-tweets-20160101-to-20190329: ok. 16 mln tweetów (plik tweets.csv, separator ';'),
  pola: id, user, fullname, url, timestamp, replies, likes, retweets, text,
- kaushiksuresh147/bitcoin-tweets: tweety z #bitcoin / #btc z lat 2021-2023 (separator ','),
  pola m.in.: user_name, user_followers, user_verified, date, text, hashtags, source, is_retweet.
Zbiory zebrano różnymi metodami (inne słowa kluczowe i próbkowanie), więc liczba tweetów nie jest
porównywalna między nimi - do indeksów używać tonu i udziałów, nie surowych liczb.

Pobranie (wymaga KAGGLE_API_TOKEN w .env): python -m src.text.kaggle_tweets --download
Wczytanie do plików miesięcznych:          python -m src.text.kaggle_tweets
Wyjście: data/raw/text/tweets/<RRRR-MM>.parquet (kolumna created w UTC, kolumna dataset = źródło).
Pliki CSV czytamy kawałkami (kilka GB), więc najpierw powstają części, potem łączymy je w miesiące.
"""
import argparse
import csv
import io
import re
import sys
import glob
import os
import shutil
import zipfile

import pandas as pd

KAGGLE_DIR = os.path.join("data", "raw", "text", "kaggle")
OUT_DIR = os.path.join("data", "raw", "text", "tweets")
PARTS = os.path.join(OUT_DIR, "_czesci")
DATASETS = {
    "alaix14/bitcoin-tweets-20160101-to-20190329": "alaix14",
    "kaushiksuresh147/bitcoin-tweets": "kaushiksuresh147",
}
CHUNK = 500_000
csv.field_size_limit(min(sys.maxsize, 2**31 - 1))
COLS = ["created", "user", "text", "likes", "retweets", "replies", "followers", "verified", "is_retweet", "dataset"]


def download() -> None:
    env = dict(line.strip().split("=", 1) for line in open(".env", encoding="utf-8") if "=" in line)
    os.environ["KAGGLE_API_TOKEN"] = env["KAGGLE_API_TOKEN"].strip().strip('"')
    from kaggle.api.kaggle_api_extended import KaggleApi
    api = KaggleApi()
    api.authenticate()
    for ref, name in DATASETS.items():
        api.dataset_download_files(ref, path=os.path.join(KAGGLE_DIR, name), unzip=False, quiet=False)


def _normalize_alaix(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "created": pd.to_datetime(df["timestamp"], utc=True, errors="coerce").dt.tz_localize(None),
        "user": df["user"], "text": _clean_text(df["text"]),
        "likes": pd.to_numeric(df["likes"], errors="coerce"), "retweets": pd.to_numeric(df["retweets"], errors="coerce"),
        "replies": pd.to_numeric(df["replies"], errors="coerce"),
        "followers": pd.NA, "verified": pd.NA, "is_retweet": df["text"].astype(str).str.startswith("RT @"),
        "dataset": "alaix14",
    })


def _normalize_kaushik(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "created": pd.to_datetime(df["date"], errors="coerce"),
        "user": df["user_name"], "text": df["text"],
        "likes": pd.NA, "retweets": pd.NA, "replies": pd.NA,
        "followers": pd.to_numeric(df["user_followers"], errors="coerce"),
        "verified": df["user_verified"].astype(str).str.lower().eq("true"),
        "is_retweet": df["is_retweet"].astype(str).str.lower().eq("true"),
        "dataset": "kaushiksuresh147",
    })


RECORD_START = re.compile(rb"^\d{15,20};")


def _read_alaix(fh, chunk: int = CHUNK):
    """Własny parser pliku alaix14: cudzysłowy bywają niezamknięte, co psuje parser CSV.
    Rekord zaczyna się od numerycznego id; tekst (ostatnie pole) może zawierać ';' i nowe linie."""
    cols = ["id", "user", "fullname", "url", "timestamp", "replies", "likes", "retweets", "text"]
    rows, buf = [], None
    next(fh)                                             # nagłówek
    for raw in fh:
        if RECORD_START.match(raw):
            if buf is not None:
                rows.append(buf)
            buf = raw.rstrip(b"\r\n").decode("utf-8", "replace").split(";", 8)
            if len(rows) >= chunk:
                yield pd.DataFrame([r for r in rows if len(r) == 9], columns=cols)
                rows = []
        elif buf is not None and len(buf) == 9:          # kontynuacja wieloliniowego tweeta
            buf[8] += "\n" + raw.rstrip(b"\r\n").decode("utf-8", "replace")
    if buf is not None:
        rows.append(buf)
    if rows:
        yield pd.DataFrame([r for r in rows if len(r) == 9], columns=cols)


def _clean_text(s: pd.Series) -> pd.Series:
    quoted = s.str.startswith('"') & s.str.endswith('"') & (s.str.len() > 1)
    return s.where(~quoted, s.str[1:-1].str.replace('""', '"', regex=False))


def _write_parts(df: pd.DataFrame, tag: str) -> int:
    df = df.dropna(subset=["created", "text"])
    df = df[(df["created"] >= "2009-01-01") & (df["created"] <= pd.Timestamp.today())]
    for month, part in df.groupby(df["created"].dt.to_period("M")):
        part[COLS].to_parquet(os.path.join(PARTS, f"{month}__{tag}.parquet"), index=False)
    return len(df)


def _read_csv_tolerant(fh, chunk: int = CHUNK):
    """Parser CSV z Pythona: nie przerywa się na uszkodzonym wierszu (parser pandas C tak)."""
    text = io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace", newline="")
    reader = csv.reader(text)
    header = next(reader)
    rows = []
    for row in reader:
        if len(row) == len(header):
            rows.append(row)
        if len(rows) >= chunk:
            yield pd.DataFrame(rows, columns=header)
            rows = []
    if rows:
        yield pd.DataFrame(rows, columns=header)


def convert(only: list[str] | None = None) -> None:
    names = [n for n in DATASETS.values() if not only or n in only]
    os.makedirs(PARTS, exist_ok=True)
    for name in names:                                   # usuwamy tylko części przeliczanych zbiorów
        for old in glob.glob(os.path.join(PARTS, f"*__{name}_*.parquet")):
            os.remove(old)
    for name in names:
        for zpath in glob.glob(os.path.join(KAGGLE_DIR, name, "*.zip")):
            with zipfile.ZipFile(zpath) as zf:
                for info in zf.infolist():
                    if not info.filename.endswith(".csv"):
                        continue
                    alaix = name == "alaix14"
                    reader = _read_alaix(zf.open(info)) if alaix else _read_csv_tolerant(zf.open(info))
                    total = 0
                    for i, chunk in enumerate(reader):
                        norm = _normalize_alaix(chunk) if alaix else _normalize_kaushik(chunk)
                        total += _write_parts(norm, f"{name}_{os.path.basename(info.filename)[:-4]}_{i:04d}")
                        print(f"  {name}/{info.filename}: kawałek {i}, łącznie {total:,} tweetów", flush=True)
    # łączenie części w pliki miesięczne
    months = sorted({os.path.basename(p).split("__")[0] for p in glob.glob(os.path.join(PARTS, "*.parquet"))})
    summary = []
    for m in months:
        df = pd.concat([pd.read_parquet(p) for p in glob.glob(os.path.join(PARTS, f"{m}__*.parquet"))], ignore_index=True)
        df = df.drop_duplicates(["created", "user", "text"]).sort_values("created")
        df.to_parquet(os.path.join(OUT_DIR, f"{m}.parquet"), index=False)
        summary.append({"miesiac": m, "tweety": len(df), "zbiory": ",".join(sorted(df["dataset"].unique()))})
    shutil.rmtree(PARTS)
    s = pd.DataFrame(summary)
    print(f"{s['tweety'].sum():,} tweetów w {len(s)} miesiącach -> {OUT_DIR}")
    s["rok"] = s["miesiac"].str[:4]
    print(s.groupby("rok")["tweety"].sum().to_string())


def main() -> None:
    parser = argparse.ArgumentParser(description="Tweety o Bitcoinie z Kaggle (CC0)")
    parser.add_argument("--download", action="store_true", help="pobierz zbiory z Kaggle")
    parser.add_argument("--only", nargs="+", choices=list(DATASETS.values()),
                        help="przelicz tylko wybrane zbiory (części pozostałych zostają)")
    args = parser.parse_args()
    if args.download:
        download()
    convert(args.only)


if __name__ == "__main__":
    main()
