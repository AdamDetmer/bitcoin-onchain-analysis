"""Wczytanie zrzutów Reddita (.zst, jeden obiekt JSON na linię) do plików miesięcznych.

Wejście: data/raw/text/reddit_dumps/**/<Subreddit>_submissions.zst i <Subreddit>_comments.zst
(z python -m src.text.reddit_torrent). Plik czytamy strumieniowo - nie mieści się w pamięci.

Wyjście, w tym samym formacie co src/text/reddit.py:
- posty:      data/raw/text/reddit/<Subreddit>_<RRRR-MM>.parquet
- komentarze: data/raw/text/reddit_comments/<Subreddit>_<RRRR-MM>.parquet
Zrzut jest pełniejszy niż arctic_shift, więc nadpisuje miesiące z arctic_shift do końca zrzutu
(12.2024); późniejsze miesiące dociąga python -m src.text.reddit --start 2025-01.

Uruchomienie z katalogu głównego repo:
    python -m src.text.reddit_dumps
"""
import glob
import io
import json
import os

import pandas as pd
import zstandard

IN_DIR = os.path.join("data", "raw", "text", "reddit_dumps")
POSTS_DIR = os.path.join("data", "raw", "text", "reddit")
COMMENTS_DIR = os.path.join("data", "raw", "text", "reddit_comments")
REMOVED = {"[deleted]", "[removed]"}
POST_FIELDS = ["id", "created_utc", "subreddit", "author", "title", "selftext", "score", "num_comments",
               "link_flair_text"]
COMMENT_FIELDS = ["id", "created_utc", "subreddit", "author", "body", "score", "link_id", "parent_id"]


def read_zst(path: str):
    """Kolejne obiekty JSON z pliku .zst (duże okno kompresji - jak w skryptach Watchful1)."""
    with open(path, "rb") as fh:
        reader = zstandard.ZstdDecompressor(max_window_size=2**31).stream_reader(fh)
        for line in io.TextIOWrapper(reader, encoding="utf-8", errors="replace"):
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def _flush(rows: list[dict], fields: list[str], out_dir: str, sub: str, month: str, text_col: str) -> int:
    df = pd.DataFrame(rows, columns=fields)
    df["created_utc"] = pd.to_numeric(df["created_utc"], errors="coerce").astype("int64")
    df["score"] = pd.to_numeric(df["score"], errors="coerce").fillna(0).astype("int64")
    if "num_comments" in df:
        df["num_comments"] = pd.to_numeric(df["num_comments"], errors="coerce").fillna(0).astype("int64")
    df["created"] = pd.to_datetime(df["created_utc"], unit="s")
    df["text_removed"] = df[text_col].isin(REMOVED)
    df = df.drop_duplicates("id").sort_values("created_utc")
    df.to_parquet(os.path.join(out_dir, f"{sub}_{month}.parquet"), index=False)
    return len(df)


def convert(path: str, kind: str) -> None:
    sub = os.path.basename(path).rsplit("_", 1)[0]
    fields, out_dir, text_col = ((POST_FIELDS, POSTS_DIR, "selftext") if kind == "submissions"
                                 else (COMMENT_FIELDS, COMMENTS_DIR, "body"))
    os.makedirs(out_dir, exist_ok=True)
    # zrzut jest posortowany po czasie, więc zapisujemy miesiąc, gdy tylko się skończy
    month, rows, n_total, n_months = None, [], 0, 0
    for obj in read_zst(path):
        ts = obj.get("created_utc")
        if ts is None:
            continue
        m = pd.Timestamp(int(float(ts)), unit="s").strftime("%Y-%m")
        if month is not None and m != month and rows:
            n_total += _flush(rows, fields, out_dir, sub, month, text_col)
            n_months += 1
            rows = []
        month = m
        rows.append({f: obj.get(f) for f in fields})
    if rows:
        n_total += _flush(rows, fields, out_dir, sub, month, text_col)
        n_months += 1
    print(f"r/{sub} {kind}: {n_total} wpisów w {n_months} miesiącach -> {out_dir}")


def main() -> None:
    files = sorted(glob.glob(os.path.join(IN_DIR, "**", "*.zst"), recursive=True))
    if not files:
        raise SystemExit(f"Brak plików .zst w {IN_DIR} - najpierw python -m src.text.reddit_torrent")
    for path in files:
        kind = "comments" if path.endswith("_comments.zst") else "submissions"
        convert(path, kind)


if __name__ == "__main__":
    main()
