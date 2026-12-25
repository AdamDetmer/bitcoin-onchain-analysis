"""Polymarket: rynki progowe na cenę BTC ("Bitcoin above X on DATA?") - publiczne API bez klucza, tylko odczyt.

Rozliczenie: cena BTC/USDT na Binance o 12:00 czasu nowojorskiego. Zapisujemy opis kontraktów (próg, termin, obrót, wynik) i ceny
"Yes" (= prawdopodobieństwo według grających) z ostatnich 8 dni przed rozliczeniem.

    python -m src.market.polymarket --events      # opis kontraktów -> data/raw/market/polymarket_events.parquet
    python -m src.market.polymarket --prices      # ceny            -> data/raw/market/polymarket_prices.parquet (wznawialne)
"""
import argparse
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests

RAW = os.path.join("data", "raw", "market")
EVENTS, PRICES = (os.path.join(RAW, f"polymarket_{n}.parquet") for n in ("events", "prices"))
GAMMA, PRICES_URL = "https://gamma-api.polymarket.com", "https://data-api.polymarket.com/v2/prices-history"
DAILY_FROM = "2025-09-01"                                     # od tego dnia ok. 11 progów dziennie
S = requests.Session()


def get(url: str, **params):
    for k in range(5):
        r = S.get(url, params=params, timeout=40)
        if r.status_code == 429 or r.status_code >= 500:            # limit zapytań: czekamy, nie obchodzimy
            time.sleep(float(r.headers.get("Retry-After", 5 * 2 ** k)))
            continue
        r.raise_for_status()
        return r.json()
    r.raise_for_status()


def events() -> pd.DataFrame:
    rows, off = [], 0
    while True:
        page = get(f"{GAMMA}/events", series_id=45, closed="true", limit=100, offset=off, order="endDate", ascending="true")
        for e in page:
            for m in e["markets"]:
                q = m.get("question") or ""
                k = re.search(r"above \$?([\d,.]+)\s*([kK])?", q)
                if not k or not m.get("clobTokenIds"):
                    continue
                strike = float(k[1].strip(",.").replace(",", "")) * (1000 if k[2] else 1)
                out = json.loads(m.get("outcomePrices") or "[]")
                rows.append({"event": e["slug"], "question": q, "strike": strike, "end": m.get("endDate"), "created": m.get("createdAt"),
                             "volume": float(m.get("volumeNum") or 0), "token_yes": json.loads(m["clobTokenIds"])[0], "wynik": float(out[0]) if out else None})
        off += len(page)
        if len(page) < 100:
            break
    d = pd.DataFrame(rows).drop_duplicates("token_yes")
    for c in ("end", "created"):
        d[c] = pd.to_datetime(d[c], utc=True, format="ISO8601")
    return d


def price(row) -> pd.DataFrame:
    """Siatka 12 h (godzinowa jest tylko dla ostatnich ok. 2 mies.). Cena z chwili t = początek przedziału (sprawdzone na siatce 1 h)."""
    end = int(row.end.timestamp())
    h = get(PRICES_URL, tokenId=row.token_yes, start=end - 8 * 86400, end=end, bucketSeconds=43200).get("data", [])
    h = [x for x in h if x["resolution_seconds"] == 43200]          # bez wpisów o rozliczeniu (0 s)
    return pd.DataFrame({"token_yes": row.token_yes, "t": [x["timestamp"] for x in h], "p": [x["price"] for x in h]})


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", action="store_true")
    ap.add_argument("--prices", action="store_true")
    a = ap.parse_args()
    if a.events:
        d = events()
        d.to_parquet(EVENTS, index=False)
        day = d.groupby(d["end"].dt.date)
        print(f"{len(d)} kontraktów, {d['event'].nunique()} dni rozliczenia, {d['end'].min():%Y-%m-%d} - {d['end'].max():%Y-%m-%d}")
        print(day.agg(n=("strike", "size"), obrot=("volume", "sum")).groupby(lambda x: f"{x:%Y-%m}").agg(dni=("n", "size"), progi=("n", "mean"), obrot=("obrot", "median")).round(0).to_string())
    if a.prices:
        d = pd.read_parquet(EVENTS)
        d = d[d["end"] >= DAILY_FROM]
        old = pd.read_parquet(PRICES) if os.path.exists(PRICES) else pd.DataFrame(columns=["token_yes", "t", "p"])
        todo = list(d[~d["token_yes"].isin(old["token_yes"])].itertuples())
        t0 = time.time()
        for i in range(0, len(todo), 400):
            with ThreadPoolExecutor(4) as ex:
                old = pd.concat([old, *ex.map(price, todo[i:i + 400])], ignore_index=True)
            old.to_parquet(PRICES, index=False)
            print(f"  {min(i + 400, len(todo))}/{len(todo)}, {time.time() - t0:.0f} s", flush=True)


if __name__ == "__main__":
    main()
