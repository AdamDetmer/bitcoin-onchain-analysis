"""Wpisy i ogłoszenia wpływowych uczestników rynku BTC: jedna tabela zdarzeń z dokładnym czasem.

Źródła - tylko oficjalne API albo opublikowane zbiory z podaną licencją (bez własnego scrapingu X;
regulamin X go zabrania, a oficjalne API X jest płatne - patrz README projektu):
  strategy_8k   - raporty 8-K Strategy (MicroStrategy) w SEC EDGAR: oficjalne API, czas przyjęcia
                  raportu co do sekundy; z treści liczba kupionych BTC i kwota (cotygodniowe zakupy) -
                  treść tylko z nagłówkiem kontaktowym SEC_USER_AGENT w .env (wymóg SEC), bez niego metadane
  musk          - wpisy @elonmusk 2010-04.2025, Kaggle dadalyndell/elon-musk-tweets-2010-to-2025-march
                  (licencja "other"; zbiór autora łączący wcześniejsze zbiory i własne pobranie)
  trump_twitter - wpisy @realDonaldTrump 2009-06.2020, Kaggle austinreese/trump-tweets (CC0)
  trump_truth   - wpisy Trumpa na Truth Social 2025-2026, Kaggle epurevsuren/donald-trump-truths-dataset (ODbL)

Wynik: data/raw/events/influencers.parquet
  time (UTC), source, account, platform, text, btc (wpis o BTC/krypto - słowa kluczowe), url, extra (JSON)
Uruchomienie z katalogu głównego repo:
    python -m src.events.influencers [--only strategy_8k musk trump_twitter trump_truth]
"""
import argparse
import io
import json
import os
import re
import time
import zipfile

import pandas as pd
import requests

OUT = os.path.join("data", "raw", "events", "influencers.parquet")
RAW_DIR = os.path.join("data", "raw", "events", "influencers")
SEC_HEADERS = {"User-Agent": "bitcoin-thesis-research-script"}


def _sec_doc_headers() -> dict | None:
    """Treść dokumentów z www.sec.gov wymaga nagłówka User-Agent z danymi kontaktowymi (zasady SEC);
    podaje go użytkownik w .env jako SEC_USER_AGENT (np. "Imię Nazwisko adres@uczelnia.pl").
    Bez niego bierzemy tylko metadane z data.sec.gov (czas przyjęcia raportu, punkty 8-K)."""
    ua = os.environ.get("SEC_USER_AGENT")
    if not ua and os.path.exists(".env"):
        for line in open(".env", encoding="utf-8"):
            if line.strip().startswith("SEC_USER_AGENT="):
                ua = line.split("=", 1)[1].strip().strip('"').strip("'")
    return {"User-Agent": ua} if ua else None
STRATEGY_CIK = "0001050446"

BTC_WORDS = re.compile(r"\b(?:bitcoin|btc|₿|crypto\w*|blockchain|satoshi|sats|hodl|stablecoin\w*|digital (?:asset|gold|currency)|"
                       r"strategic (?:bitcoin )?reserve|dogecoin|ethereum|eth)\b", re.I)   # nie "doge": departament DOGE


def _btc(text: pd.Series) -> pd.Series:
    return text.fillna("").str.contains(BTC_WORDS)


# --- Strategy: raporty 8-K w SEC EDGAR ------------------------------------------------------------

_ACQ = re.compile(r"acquired\s+(?:an\s+aggregate\s+of\s+)?(?:approximately\s+)?([\d,]+)\s+bitcoins?", re.I)
_PRICE = re.compile(r"aggregate\s+purchase\s+price\s+of\s+approximately\s+\$([\d,.]+)\s*(million|billion)", re.I)


def strategy_8k(max_docs: int | None = None) -> pd.DataFrame:
    r = requests.get(f"https://data.sec.gov/submissions/CIK{STRATEGY_CIK}.json", headers=SEC_HEADERS, timeout=60)
    r.raise_for_status()
    sub = r.json()
    frames = [pd.DataFrame(sub["filings"]["recent"])]
    for f in sub["filings"].get("files", []):
        rr = requests.get(f"https://data.sec.gov/submissions/{f['name']}", headers=SEC_HEADERS, timeout=60)
        rr.raise_for_status()
        frames.append(pd.DataFrame(rr.json()))
        time.sleep(0.3)
    F = pd.concat(frames, ignore_index=True)
    F = F[F["form"] == "8-K"].copy()
    F["time"] = pd.to_datetime(F["acceptanceDateTime"], utc=True).dt.tz_localize(None)
    F = F[F["time"] >= "2020-08-01"].sort_values("time")        # pierwszy zakup BTC: 11.08.2020
    cache_dir = os.path.join(RAW_DIR, "strategy_8k")
    os.makedirs(cache_dir, exist_ok=True)
    doc_headers = _sec_doc_headers()
    rows = []
    for _, f in F.head(max_docs or len(F)).iterrows():
        acc = f["accessionNumber"].replace("-", "")
        url = f"https://www.sec.gov/Archives/edgar/data/{int(STRATEGY_CIK)}/{acc}/{f['primaryDocument']}"
        path = os.path.join(cache_dir, f"{acc}.htm")
        if not os.path.exists(path) and doc_headers:
            rr = requests.get(url, headers=doc_headers, timeout=60)
            if rr.status_code == 200:
                with open(path, "w", encoding="utf-8") as fh:
                    fh.write(rr.text)
            time.sleep(0.25)                                      # SEC: max 10 zapytań na sekundę
        items = str(f.get("items") or "")
        if not os.path.exists(path):          # bez treści: metadane; zakupy BTC ogłaszane w pkt 8.01/7.01
            likely = ("8.01" in items or "7.01" in items)
            rows.append({"time": f["time"], "source": "strategy_8k", "account": "Strategy (SEC 8-K)", "platform": "SEC EDGAR",
                         "text": f"8-K, punkty {items}" + (" (prawdopodobnie ogłoszenie zakupu BTC)" if likely else ""),
                         "btc": likely, "url": url, "extra": json.dumps({"btc_acquired": None, "usd": None, "items": items,
                                                                          "z_tresci": False})})
            continue
        html = open(path, encoding="utf-8").read()
        text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html)).replace("&nbsp;", " ").replace("&#160;", " ")
        m, p = _ACQ.search(text), _PRICE.search(text)
        btc = int(m.group(1).replace(",", "")) if m else None
        usd = float(p.group(1).replace(",", "")) * (1e9 if p and p.group(2).lower() == "billion" else 1e6) if p else None
        rows.append({"time": f["time"], "source": "strategy_8k", "account": "Strategy (SEC 8-K)", "platform": "SEC EDGAR",
                     "text": (f"8-K: zakup {btc:,} BTC za {usd / 1e6:,.1f} mln USD" if btc else "8-K bez informacji o zakupie BTC"),
                     "btc": bool(btc), "url": url,
                     "extra": json.dumps({"btc_acquired": btc, "usd": usd, "items": items, "z_tresci": True})})
    return pd.DataFrame(rows)


# --- opublikowane zbiory (Kaggle) -------------------------------------------------------------------

KAGGLE = {
    "musk": ("dadalyndell/elon-musk-tweets-2010-to-2025-march", "all_musk_posts.csv"),
    "trump_twitter": ("austinreese/trump-tweets", "realdonaldtrump.csv"),
    "trump_truth": ("epurevsuren/donald-trump-truths-dataset", "trump_truths.csv"),
}


def _kaggle_csv(name: str) -> pd.DataFrame:
    ref, fname = KAGGLE[name]
    d = os.path.join(RAW_DIR, name)
    os.makedirs(d, exist_ok=True)
    target = os.path.join(d, fname)
    if not os.path.exists(target):
        from kaggle.api.kaggle_api_extended import KaggleApi
        api = KaggleApi()
        api.authenticate()
        api.dataset_download_file(ref, fname, path=d)
        z = target + ".zip"
        if os.path.exists(z):
            with zipfile.ZipFile(z) as zf:
                zf.extractall(d)
            os.remove(z)
    return pd.read_csv(target, low_memory=False)


def _pick(df: pd.DataFrame, *cands: str) -> str:
    low = {c.lower(): c for c in df.columns}
    for c in cands:
        if c.lower() in low:
            return low[c.lower()]
    raise KeyError(f"brak kolumn {cands} w {list(df.columns)}")


def kaggle_source(name: str) -> pd.DataFrame:
    df = _kaggle_csv(name)
    tcol = _pick(df, "createdAt", "created_at", "date", "datetime", "timestamp", "created")
    xcol = _pick(df, "fullText", "text", "content", "tweet", "post", "body")
    t = pd.to_datetime(df[tcol], errors="coerce", utc=True, format="mixed").dt.tz_localize(None)
    acc = {"musk": "elonmusk", "trump_twitter": "realDonaldTrump", "trump_truth": "realDonaldTrump"}[name]
    plat = "Truth Social" if name == "trump_truth" else "X/Twitter"
    try:
        ucol = _pick(df, "url", "twitterUrl", "link", "uri")
        url = df[ucol].astype(str)
    except KeyError:
        url = ""
    out = pd.DataFrame({"time": t, "source": name, "account": acc, "platform": plat, "text": df[xcol].astype(str),
                        "url": url, "extra": ""})
    out["btc"] = _btc(out["text"])
    return out.dropna(subset=["time"])


SOURCES = {"strategy_8k": strategy_8k, "musk": lambda: kaggle_source("musk"),
           "trump_twitter": lambda: kaggle_source("trump_twitter"), "trump_truth": lambda: kaggle_source("trump_truth")}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", nargs="+", choices=list(SOURCES))
    a = ap.parse_args()
    old = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame()
    new = []
    for name in a.only or list(SOURCES):
        try:
            d = SOURCES[name]()
        except Exception as e:                        # jedno źródło nie blokuje reszty
            print(f"{name}: błąd - {type(e).__name__}: {e}")
            continue
        if d.empty:
            print(f"{name}: brak wpisów")
            continue
        new.append(d)
        print(f"{name}: {len(d):,} wpisów ({d['time'].min():%Y-%m-%d} - {d['time'].max():%Y-%m-%d}), o BTC/krypto: {int(d['btc'].sum()):,}")
    if not new:
        return
    new = pd.concat(new, ignore_index=True)
    if len(old):
        old = old[~old["source"].isin(new["source"].unique())]
        new = pd.concat([old, new], ignore_index=True)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    new.sort_values("time").to_parquet(OUT, index=False)
    print(f"Razem: {len(new):,} zdarzeń -> {OUT}")


if __name__ == "__main__":
    main()
