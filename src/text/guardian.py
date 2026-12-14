"""Artykuły The Guardian o Bitcoinie i kryptowalutach (Open Platform, pełne teksty), od 2009 r.

Prasa głównego nurtu - inny głos niż media społecznościowe (tłum) i portale branżowe (CryptoVision).
Pobieramy tytuł, lead, pełny tekst i dział; teksty służą tylko do analizy (sentyment, tematy) -
w pracy pokazujemy wyłącznie statystyki zagregowane (warunek darmowego klucza).

Uwaga mediów jest porównywalna w czasie tylko jako udział: dlatego pobieramy też miesięczną liczbę
wszystkich artykułów Guardiana i liczymy liczbę artykułów o krypto na 1000 artykułów.

Klucz: .env -> GUARDIAN_API_KEY=... (darmowy klucz developerski: 500 zapytań dziennie, 1 na sekundę).
Zapis:
- data/raw/text/guardian/articles.parquet - artykuły (kolumna created w UTC),
- data/raw/text/guardian/monthly_totals.parquet - liczba wszystkich artykułów w miesiącu,
- data/raw/sentiment/guardian_daily.parquet - dziennie: liczba artykułów o BTC i o krypto, udział.

Uruchomienie z katalogu głównego repo (ok. 15 min, wznawialne):
    python -m src.text.guardian
"""
import os
import time

import pandas as pd
import requests

API = "https://content.guardianapis.com/search"
ENV_PATH = ".env"
OUT_DIR = os.path.join("data", "raw", "text", "guardian")
ARTICLES = os.path.join(OUT_DIR, "articles.parquet")
TOTALS = os.path.join(OUT_DIR, "monthly_totals.parquet")
DAILY = os.path.join("data", "raw", "sentiment", "guardian_daily.parquet")
START = "2009-01-01"
QUERY = 'bitcoin OR cryptocurrency OR cryptocurrencies OR "crypto exchange" OR blockchain OR ethereum OR stablecoin'
BTC_PATTERN = r"(?i)\bbitcoin"
PAUSE_S = 1.1


def _key() -> str:
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            k, _, v = line.partition("=")
            if k.strip() == "GUARDIAN_API_KEY" and v.strip():
                return v.strip().strip('"').strip("'")
    raise KeyError("W .env brakuje GUARDIAN_API_KEY")


def _get(params: dict) -> dict:
    params = {**params, "api-key": _key()}
    for attempt in range(1, 6):
        try:
            resp = requests.get(API, params=params, timeout=60)
        except (requests.ConnectionError, requests.Timeout):
            time.sleep(10 * attempt)
            continue
        if resp.status_code == 429:
            raise RuntimeError("Guardian: wyczerpany dzienny limit zapytań - uruchom ponownie jutro (wznawia się)")
        if resp.status_code < 500:
            resp.raise_for_status()
            time.sleep(PAUSE_S)
            return resp.json()["response"]
        time.sleep(10 * attempt)
    resp.raise_for_status()


def fetch_articles(since: str) -> pd.DataFrame:
    rows, page, pages = [], 1, 1
    while page <= pages:
        r = _get({"q": QUERY, "from-date": since, "order-by": "oldest", "page-size": 200, "page": page,
                  "show-fields": "headline,trailText,bodyText,wordcount,byline"})
        pages = r["pages"]
        for a in r["results"]:
            f = a.get("fields", {})
            rows.append({"id": a["id"], "created": a["webPublicationDate"], "section": a.get("sectionName"),
                         "type": a.get("type"), "title": f.get("headline") or a.get("webTitle"),
                         "trail": f.get("trailText"), "body": f.get("bodyText"),
                         "wordcount": pd.to_numeric(f.get("wordcount"), errors="coerce"), "url": a.get("webUrl")})
        print(f"  strona {page}/{pages}", flush=True)
        page += 1
    df = pd.DataFrame(rows)
    if not df.empty:
        df["created"] = pd.to_datetime(df["created"], utc=True).dt.tz_localize(None)
    return df


def fetch_totals(months: pd.PeriodIndex, done: pd.DataFrame | None) -> pd.DataFrame:
    have = set() if done is None else set(done["month"])
    current = pd.Period(pd.Timestamp.today(), freq="M")
    rows = [] if done is None else done[done["month"] != str(current)].to_dict("records")
    for m in months:
        if str(m) in have and m != current:
            continue
        r = _get({"from-date": f"{m.start_time:%Y-%m-%d}", "to-date": f"{m.end_time:%Y-%m-%d}", "page-size": 1})
        rows.append({"month": str(m), "all_articles": r["total"]})
    return pd.DataFrame(rows).drop_duplicates("month", keep="last").sort_values("month")


def daily(articles: pd.DataFrame, totals: pd.DataFrame) -> pd.DataFrame:
    a = articles[articles["type"].eq("article")].copy()
    a["date"] = a["created"].dt.normalize()
    text = a["title"].fillna("") + " " + a["trail"].fillna("") + " " + a["body"].fillna("")
    a["btc"] = text.str.contains(BTC_PATTERN, regex=True)
    days = pd.date_range(START, pd.Timestamp.today().normalize(), freq="D")
    out = pd.DataFrame(index=days)
    out["guardian_crypto_articles"] = a.groupby("date").size().reindex(days, fill_value=0)
    out["guardian_btc_articles"] = a[a["btc"]].groupby("date").size().reindex(days, fill_value=0)
    # mianownik: średnia dzienna liczba wszystkich artykułów w danym miesiącu
    t = totals.assign(month=pd.PeriodIndex(totals["month"], freq="M"))
    per_day = t.set_index("month")["all_articles"] / t.set_index("month").index.days_in_month
    out["guardian_all_per_day"] = pd.Series(days.to_period("M"), index=days).map(per_day).values
    out["guardian_btc_share"] = 1000 * out["guardian_btc_articles"] / out["guardian_all_per_day"]
    out.index.name = "date"
    return out.reset_index()


def main() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    old = pd.read_parquet(ARTICLES) if os.path.exists(ARTICLES) else None
    since = START if old is None else f"{old['created'].max() - pd.Timedelta(days=3):%Y-%m-%d}"
    print(f"Artykuły od {since}:")
    new = fetch_articles(since)
    arts = new if old is None else pd.concat([old, new]).drop_duplicates("id", keep="last")
    arts = arts.sort_values("created").reset_index(drop=True)
    arts.to_parquet(ARTICLES, index=False)
    print(f"{len(arts)} artykułów ({arts['created'].min():%Y-%m-%d} - {arts['created'].max():%Y-%m-%d}) -> {ARTICLES}")

    months = pd.period_range(START, pd.Timestamp.today(), freq="M")
    totals = fetch_totals(months, pd.read_parquet(TOTALS) if os.path.exists(TOTALS) else None)
    totals.to_parquet(TOTALS, index=False)
    d = daily(arts, totals)
    d.to_parquet(DAILY, index=False)
    print(f"Dziennie: {len(d)} dni -> {DAILY}")
    print(d.set_index("date")[["guardian_crypto_articles", "guardian_btc_articles"]].resample("YE").sum().to_string())


if __name__ == "__main__":
    main()
