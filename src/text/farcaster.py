"""Farcaster: tłum krypto-natywny (pomysł IV-33). Zbiór jc4p/farcaster-casts z Hugging Face (licencja MIT, 200 mln wpisów, 2021 - 10.2025).

Plik ma 27 GB, więc czytamy go strumieniowo grupami wierszy i tylko w potrzebnych kolumnach, a na dysk zapisujemy wyłącznie wpisy o bitcoinie.
Każda grupa wierszy to osobny plik w katalogu part/, więc przerwane pobieranie rusza od miejsca, w którym stanęło.

    python -m src.text.farcaster --schema            # nazwy kolumn i liczba grup
    python -m src.text.farcaster --download          # ok. 15-40 min, zależnie od łącza
    python -m src.text.farcaster --score             # ton (Twitter-RoBERTa), GPU, kilka minut
Wynik: data/raw/text/farcaster/part/*.parquet, data/processed/nlp/farcaster_daily.parquet
"""
from __future__ import annotations

import argparse
import glob
import os
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

PATH = "datasets/jc4p/farcaster-casts/casts.parquet"
DIR = os.path.join("data", "raw", "text", "farcaster", "part")
BTC = r"(?i)\b(?:bitcoin|btc|sats?)\b|\$btc"
EPOCH = pd.Timestamp("2021-01-01")                                                # zegar Farcastera liczy sekundy od 2021-01-01


def _open():
    import pyarrow.parquet as pq
    from huggingface_hub import HfFileSystem
    return pq.ParquetFile(HfFileSystem().open(PATH, block_size=8 * 2 ** 20), pre_buffer=True)


def schema() -> None:
    f = _open()
    g = f.metadata.row_group(0)
    print(f.schema_arrow, "\ngrup:", f.metadata.num_row_groups, "wierszy:", f.metadata.num_rows)
    print({g.column(i).path_in_schema: round(sum(f.metadata.row_group(k).column(i).total_compressed_size for k in range(f.metadata.num_row_groups)) / 1e9, 2) for i in range(g.num_columns)}, "GB")


def download(cols: list[str], jobs: int = 3) -> None:
    import pyarrow.compute as pc
    os.makedirs(DIR, exist_ok=True)
    n, t0 = _open().metadata.num_row_groups, time.time()

    def work(ids):
        f, kept = _open(), 0
        for k in ids:
            out = os.path.join(DIR, f"{k:05d}.parquet")
            if os.path.exists(out):
                continue
            t = f.read_row_group(k, columns=cols)
            d = t.filter(pc.match_substring_regex(t[cols[0]], BTC)).to_pandas()
            d.to_parquet(out + ".tmp", index=False)
            os.replace(out + ".tmp", out)
            kept += len(d)
            done = len(glob.glob(os.path.join(DIR, "*.parquet")))
            if done % 20 == 0:
                print(f"  {done}/{n} grup, {(time.time() - t0) / 60:.1f} min", flush=True)
        return kept

    with ThreadPoolExecutor(jobs) as ex:
        print("nowe wpisy o bitcoinie:", sum(ex.map(work, [range(i, n, jobs) for i in range(jobs)])))


def posts() -> pd.DataFrame:
    d = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(os.path.join(DIR, "*.parquet")))], ignore_index=True)
    c = next(k for k in d if "time" in k.lower())
    if pd.api.types.is_numeric_dtype(d[c]):
        s = d[c].astype("int64")
        d["created"] = EPOCH + pd.to_timedelta(s, unit="s") if s.median() < 1e9 else pd.to_datetime(s, unit="s" if s.median() < 1e11 else "ms")
    else:
        d["created"] = pd.to_datetime(d[c], utc=True).dt.tz_localize(None)
    return d


def score() -> None:
    from src.sentiment.nlp import Scorer, clean
    d = posts()
    a = next((k for k in d if k.lower() == "fid"), None)
    t = next(k for k in d if k.lower() == "text")
    d["tekst"] = clean(d[t])
    d = d[d["tekst"].str.len() >= 10]
    d["day"] = d["created"].dt.normalize()
    d = d.drop_duplicates([k for k in (a, "tekst") if k])                         # powtarzane wpisy tego samego konta
    if a:
        d = d.sort_values("created").groupby([a, "day"]).head(5)                  # najwyżej 5 wpisów konta dziennie (automaty)
    p = Scorer("twitter")(d["tekst"].tolist())
    g = d.assign(ton=p[:, 2] - p[:, 0]).groupby("day")["ton"].agg(["mean", "size"]).rename(columns={"mean": "ton", "size": "wpisy"})
    g.rename_axis("date").to_parquet(os.path.join("data", "processed", "nlp", "farcaster_daily.parquet"))
    print(f"ocenione: {len(d):,}; dni z co najmniej 20 wpisami: {(g['wpisy'] >= 20).sum()}"); print(g.groupby(g.index.year)[["ton", "wpisy"]].mean().round(3).to_string())


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    for k in ("schema", "download", "score"):
        ap.add_argument(f"--{k}", action="store_true")
    ap.add_argument("--cols", nargs="+", default=["Text", "Timestamp", "Fid"])
    a = ap.parse_args()
    schema() if a.schema else download(a.cols) if a.download else score()
