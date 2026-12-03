"""CryptoVision: ok. 118 tys. newsów z portali krypto (CoinDesk, Cointelegraph, Decrypt,
Blockworks, CryptoNews, CryptoPanic), 08.2017-2025 - tytuł, lead, data z godziną, kryptowaluta.

Zbiór z Mendeley Data (licencja CC BY 4.0), do cytowania w pracy:
    CryptoVision: A Comprehensive Dataset for Crypto News and Sentiment Analysis,
    Mendeley Data, v2, doi:10.17632/wvjjxr8bxx.2
Surowy plik ma ok. 188 tys. wierszy, z czego ok. 69 tys. to powtórzenia tego samego adresu -
usuwamy je. Pełnych tekstów nie ma (prawa autorskie), tytuł + lead wystarczą do NLP.

To prasa branżowa, czyli inny głos niż GDELT (prasa ogólna) i Reddit (tłum).
Zapis:
- data/raw/text/cryptovision/YYYY-MM.parquet - teksty do modelu NLP (kolumna created w UTC),
- data/raw/sentiment/cryptovision_daily.parquet - dzienna liczba newsów o BTC i ich udział
  we wszystkich newsach zbioru (udział jest odporny na zmiany liczby portali w czasie).

Uruchomienie z katalogu głównego repo:
    python -m src.text.cryptovision
"""
import hashlib
import os

import pandas as pd
import requests

URL = ("https://data.mendeley.com/public-files/datasets/wvjjxr8bxx/files/"
       "effca96f-179a-473d-8364-b80094d44fe7/file_downloaded")
SHA256 = "f97947f16783eb278fe41094db0ba13c8b5f0f5d4479f17377b94204ca8e87fb"
RAW_PATH = os.path.join("data", "raw", "text", "cryptovision_raw.csv")
OUT_DIR = os.path.join("data", "raw", "text", "cryptovision")
DAILY_PATH = os.path.join("data", "raw", "sentiment", "cryptovision_daily.parquet")


def download() -> None:
    if os.path.exists(RAW_PATH):
        return
    resp = requests.get(URL, timeout=300)
    resp.raise_for_status()
    digest = hashlib.sha256(resp.content).hexdigest()
    if digest != SHA256:
        raise RuntimeError(f"suma kontrolna się nie zgadza ({digest}) - autorzy podmienili plik?")
    with open(RAW_PATH, "wb") as f:
        f.write(resp.content)
    print(f"Pobrano {len(resp.content) / 1e6:.0f} MB -> {RAW_PATH}")


def load() -> pd.DataFrame:
    df = pd.read_csv(RAW_PATH)
    df = df.rename(columns={"URL": "url", "Title": "title", "Description": "description",
                            "Date Time": "created", "Coin Type": "coin"})
    df["created"] = pd.to_datetime(df["created"], utc=True, format="mixed", errors="coerce").dt.tz_localize(None)
    df["source"] = df["url"].str.extract(r"https?://(?:www\.)?([^/]+)", expand=False)
    df = df.dropna(subset=["created", "title"]).sort_values("created")
    df = df.drop_duplicates("url", keep="first").drop_duplicates(["title", "created"])
    return df[["created", "source", "coin", "title", "description", "url"]].reset_index(drop=True)


def save_monthly(df: pd.DataFrame) -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    for month, part in df.groupby(df["created"].dt.to_period("M")):
        part.to_parquet(os.path.join(OUT_DIR, f"{month}.parquet"), index=False)


def daily(df: pd.DataFrame) -> pd.DataFrame:
    day = df["created"].dt.normalize()
    out = pd.DataFrame({
        "cv_all_articles": df.groupby(day).size(),
        "cv_btc_articles": df[df["coin"].eq("Bitcoin")].groupby(day[df["coin"].eq("Bitcoin")]).size(),
    })
    out = out.reindex(pd.date_range(out.index.min(), out.index.max(), freq="D")).fillna(0)
    out["cv_btc_share"] = out["cv_btc_articles"] / out["cv_all_articles"].where(out["cv_all_articles"] > 0)
    out.index.name = "date"
    return out.reset_index()


def main() -> None:
    download()
    df = load()
    save_monthly(df)
    print(f"{len(df)} unikalnych newsów ({df['created'].min():%Y-%m-%d} - {df['created'].max():%Y-%m-%d}), "
          f"o BTC: {df['coin'].eq('Bitcoin').sum()} -> {OUT_DIR}")
    d = daily(df)
    d.to_parquet(DAILY_PATH, index=False)
    print(f"Dziennie: {len(d)} dni -> {DAILY_PATH}")
    print(df.groupby([df["created"].dt.year, "source"]).size().unstack(fill_value=0).to_string())


if __name__ == "__main__":
    main()
