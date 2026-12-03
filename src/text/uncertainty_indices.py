"""Gotowe indeksy niepewności i uwagi z literatury, liczone z tekstów (prasa, Twitter).

Tygodniowe indeksy Luceya i współautorów (z artykułów prasowych, LexisNexis), 01.2014-12.2024:
- UCRY Policy / UCRY Price - niepewność regulacyjna i cenowa wokół krypto
  (Lucey, Vigne, Yarovaya, Wang 2022, Finance Research Letters 45, 102147),
- ICEA - uwaga mediów na środowiskowe skutki krypto, np. zużycie energii przy kopaniu
  (Wang, Lucey, Vigne, Yarovaya 2022, China Finance Review International),
- CBDC Uncertainty / CBDC Attention - cyfrowe waluty banków centralnych, od 2015,
- NFT Attention - uwaga mediów na NFT, od 2017.
Każdy tydzień (pon.-niedz.) jest znany dopiero po jego końcu, więc w danych dziennych wartość
obowiązuje od poniedziałku następnego tygodnia (bez zaglądania w przyszłość).

Dzienne indeksy z Twittera (Baker, Bloom, Davis, Renault 2021), 06.2011-04.2023
(koniec darmowego API X): TEU - niepewność gospodarcza, TMU - niepewność na rynkach;
warianty ENG (wszystkie tweety po angielsku), USA (z USA), WGT (ważone), SCA (skalowane
liczbą wszystkich tweetów - odporne na zmiany popularności Twittera).

Pliki leżą na Google Drive autorów i w Dropboxie Policy Uncertainty; jeśli link przestanie
działać, aktualny jest na sites.google.com/view/cryptocurrency-indices i policyuncertainty.com.

Uruchomienie z katalogu głównego repo:
    python -m src.text.uncertainty_indices
"""
import io
import os

import pandas as pd
import requests

RAW_DIR = os.path.join("data", "raw", "sentiment", "uncertainty_indices")
OUT_PATH = os.path.join("data", "raw", "sentiment", "uncertainty_indices_daily.parquet")
DRIVE = "https://drive.usercontent.google.com/download?id={}&export=download"
LUCEY = {   # plik -> (id na Google Drive, {kolumna w pliku: nasza nazwa})
    "ucry.csv": ("1AmPZUOvs0YWWxRSXSc9R8y8XcjhPf2C9",
                 {"UCRY Policy Index": "ucry_policy", "UCRY Price Index": "ucry_price"}),
    "icea.csv": ("1zguvnemRxy4BSSyXmVbsxZ8swmnxlxAU", {"ICEA Index": "icea"}),
    "cbdc.csv": ("14WDF8hFQe0cjvvshhx8e1r_qoGl1SMQ_",
                 {"CBDC Uncertainty Index": "cbdc_uncertainty", "CBDC Attention Index": "cbdc_attention"}),
    "nft.csv": ("13ZJ46aY32L2zPspVvvdd5wrVLGNMceJJ", {"NFTs Attention Index": "nft_attention"}),
}
TEU_URL = ("https://www.dropbox.com/scl/fi/1wvecra8elt1sipu29onm/Twitter_Economic_Uncertainty.xlsx"
           "?rlkey=sgv1uelyquj20rekoy41t16ec&dl=1")
WEEK_FFILL = 6          # wartość tygodniowa obowiązuje przez 7 dni (dzień publikacji + 6)


def _download(url: str, path: str) -> bytes:
    resp = requests.get(url, timeout=120)
    resp.raise_for_status()
    if resp.content[:15].lower().startswith(b"<!doctype html"):
        raise RuntimeError(f"zamiast pliku przyszła strona HTML (link nieaktualny?): {url}")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(resp.content)
    return resp.content


def lucey_daily(name: str, file_id: str, cols: dict) -> pd.DataFrame:
    raw = _download(DRIVE.format(file_id), os.path.join(RAW_DIR, name))
    df = pd.read_csv(io.BytesIO(raw), encoding="utf-8-sig")
    # "Timeline" = "30/12/2013 - 05/01/2014"; kolumna Date ma mieszane formaty, więc bierzemy koniec tygodnia
    week_end = pd.to_datetime(df["Timeline"].str.split(" - ").str[1].str.strip(), format="%d/%m/%Y")
    out = df[list(cols)].rename(columns=cols)
    out.insert(0, "date", week_end + pd.Timedelta(days=1))     # znane od poniedziałku po tygodniu
    return out.dropna(subset=["date"])


def teu_daily() -> pd.DataFrame:
    raw = _download(TEU_URL, os.path.join(RAW_DIR, "twitter_economic_uncertainty.xlsx"))
    df = pd.read_excel(io.BytesIO(raw))
    df.columns = [c.strip().lower().replace("-", "_") for c in df.columns]
    df["date"] = pd.to_datetime(df["date"])
    return df


def build() -> pd.DataFrame:
    weekly = None
    for name, (file_id, cols) in LUCEY.items():
        part = lucey_daily(name, file_id, cols)
        print(f"{name}: {len(part)} tygodni ({part['date'].min():%Y-%m-%d} - {part['date'].max():%Y-%m-%d})")
        weekly = part if weekly is None else weekly.merge(part, on="date", how="outer")
    teu = teu_daily()
    print(f"TEU/TMU: {len(teu)} dni ({teu['date'].min():%Y-%m-%d} - {teu['date'].max():%Y-%m-%d})")

    days = pd.date_range(min(weekly["date"].min(), teu["date"].min()),
                         max(weekly["date"].max(), teu["date"].max()) + pd.Timedelta(days=WEEK_FFILL), freq="D")
    weekly = weekly.set_index("date").reindex(days).ffill(limit=WEEK_FFILL)
    daily = weekly.join(teu.set_index("date"), how="left")
    daily.index.name = "date"
    return daily.reset_index()


def main() -> None:
    df = build()
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni, {df.shape[1] - 1} kolumn -> {OUT_PATH}")
    print(df.set_index("date").resample("YE").mean().round(1).to_string())


if __name__ == "__main__":
    main()
