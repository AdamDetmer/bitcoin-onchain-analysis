"""Oznaczone posty ze StockTwits o kryptowalutach (Hugging Face: ElKulako/stocktwits-crypto, licencja MIT).

Zbiór walidacyjny do modeli sentymentu (H1): posty z 11.2021 - 06.2022 z etykietą,
którą nadał SAM AUTOR posta (bearish / neutral / bullish) - bez ręcznego oznaczania.
Zbiór nie ma dat, więc nie służy jako szereg czasowy.

Uwaga metodologiczna: na tym zbiorze trenowano CryptoBERT (ElKulako/cryptobert),
więc CryptoBERT wypadnie na nim zawyżenie dobrze. Do uczciwego porównania modeli
używamy go dla FinBERT, LLM i własnego modelu, a CryptoBERT oceniamy na innych danych
(np. ręcznie oznaczona próba z Reddita).

Źródło do cytowania: https://ieeexplore.ieee.org/document/10223689

Uruchomienie z katalogu głównego repo (ok. 70 MB):
    python -m src.text.stocktwits_labeled
"""
import io
import os

import pandas as pd
import requests

URL = "https://huggingface.co/datasets/ElKulako/stocktwits-crypto/resolve/main/st-data-full.xlsx"
OUT_PATH = os.path.join("data", "raw", "text", "stocktwits_labeled.parquet")
LABELS = {0: "bearish", 1: "neutral", 2: "bullish"}   # kodowanie jak w modelu CryptoBERT


def fetch_stocktwits() -> pd.DataFrame:
    resp = requests.get(URL, timeout=600)
    resp.raise_for_status()
    sheets = pd.read_excel(io.BytesIO(resp.content), sheet_name=None)   # zbiór jest w dwóch arkuszach
    df = pd.concat(sheets.values(), ignore_index=True)
    df = df.dropna(subset=["text", "label"])
    df["text"] = df["text"].astype(str).str.strip()
    df["label"] = df["label"].astype(int)
    df["label_name"] = df["label"].map(LABELS)
    return df.drop_duplicates("text").reset_index(drop=True)


def main() -> None:
    df = fetch_stocktwits()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df):,} oznaczonych postów -> {OUT_PATH}")
    print(df["label_name"].value_counts().to_string())


if __name__ == "__main__":
    main()
