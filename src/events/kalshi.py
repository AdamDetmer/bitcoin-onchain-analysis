"""Oczekiwania co do danych makro z rynku predykcyjnego Kalshi (pomysł IV-32). Publiczne API bez klucza, tylko odczyt.

Kontrakty "odczyt powyżej X" dla kilku progów X dają cały rozkład oczekiwań. Bierzemy ostatnią cenę z godzinowych świec, które skończyły się
najpóźniej 25 minut przed publikacją (środek między kupnem i sprzedażą, gdy różnica <= 0,20, inaczej ostatnia transakcja). Oczekiwana wartość:
    E = najniższy próg + suma po progach P(odczyt > próg) * odstęp do następnego progu,
z prawdopodobieństwami uporządkowanymi malejąco. Zaskoczenie = odczyt - E.

Serie: CPI m/m (KXCPI), CPI bazowe m/m (KXCPICORE), nowe miejsca pracy (KXPAYROLLS), górna granica stopy Fed (KXFED).

Uruchomienie z katalogu głównego repo (ok. 2-3 min, wznawialne):
    python -m src.events.kalshi
Wynik: data/raw/events/kalshi_contracts.parquet, kalshi_surprise.parquet
"""
from __future__ import annotations

import os
import re
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import requests

API = "https://api.elections.kalshi.com/trade-api/v2"
OUT = os.path.join("data", "raw", "events")
CON, SUR = os.path.join(OUT, "kalshi_contracts.parquet"), os.path.join(OUT, "kalshi_surprise.parquet")
SERIES = {"KXCPI": "CPI", "KXCPICORE": "CPI bazowe", "KXPAYROLLS": "NFP", "KXFED": "FOMC"}
S = requests.Session()


def get(path: str, **q):
    for k in range(6):
        r = S.get(f"{API}{path}", params=q, timeout=40)
        if r.status_code == 429 or r.status_code >= 500:                         # limit zapytań: czekamy
            time.sleep(float(r.headers.get("Retry-After", 2 * 2 ** k)))
            continue
        return r.json() if r.ok else {}
    return {}


def num(s) -> float:
    m = re.search(r"-?\d[\d,]*\.?\d*|-?\.\d+", str(s))
    return float(m[0].replace(",", "")) if m else np.nan


def contracts() -> pd.DataFrame:
    rows = []
    for s, typ in SERIES.items():
        cur, ev = None, []
        while True:
            j = get("/events", series_ticker=s, status="settled", limit=200, **({"cursor": cur} if cur else {}))
            ev += [e["event_ticker"] for e in j.get("events", [])]
            cur = j.get("cursor")
            if not cur or not j.get("events"):
                break
        with ThreadPoolExecutor(3) as ex:
            found = list(ex.map(lambda e: (get("/historical/markets", event_ticker=e, limit=100).get("markets") or get("/markets", event_ticker=e, limit=100).get("markets") or []), ev))
        for e, ms in zip(ev, found):
            for m in ms:
                k = re.search(r"-T(-?[\d.]+)$", m["ticker"])
                if k:
                    rows.append({"typ": typ, "seria": m["ticker"].split("-")[0], "event": e, "ticker": m["ticker"], "prog": float(k[1]), "zamkniecie": m["close_time"], "wynik": m["result"], "odczyt": num(m.get("expiration_value")), "ostatnia": float(m.get("last_price_dollars") or "nan")})
        print(f"{typ}: {len(ev)} publikacji, {sum(r['typ'] == typ for r in rows)} kontraktów", flush=True)
    return pd.DataFrame(rows)


def release_times() -> pd.DataFrame:
    e = pd.read_parquet("data/processed/events/macro_5m.parquet", columns=["event_time", "event_type"])
    e["event_time"] = pd.to_datetime(e["event_time"])
    return e


def price(tk: str, series: str, t: pd.Timestamp) -> float:
    end = int((t - pd.Timedelta(minutes=25)).timestamp())
    q = dict(start_ts=end - 5 * 86400, end_ts=end, period_interval=60)
    c = get(f"/historical/markets/{tk}/candlesticks", **q).get("candlesticks") or get(f"/series/{series}/markets/{tk}/candlesticks", **q).get("candlesticks") or []
    val = np.nan
    for x in sorted((x for x in c if x["end_period_ts"] <= end), key=lambda x: x["end_period_ts"]):
        g = lambda o, k: float(((x.get(o) or {}).get(k) or (x.get(o) or {}).get(k + "_dollars")) or "nan")
        b, a, p = g("yes_bid", "close"), g("yes_ask", "close"), g("price", "close")
        if np.isfinite(b) and np.isfinite(a) and a - b <= 0.20:
            val = (a + b) / 2
        elif np.isfinite(p):
            val = p
    return val


def main() -> None:
    C, R = contracts(), release_times()
    C["zamkniecie"] = pd.to_datetime(C["zamkniecie"], utc=True).dt.tz_localize(None)
    base = {"CPI": "CPI", "CPI bazowe": "CPI", "NFP": "NFP", "FOMC": "FOMC"}
    times = {}
    for (typ, ev), g in C.groupby(["typ", "event"]):                              # publikacja najbliższa zamknięciu rynku
        t = R.loc[R["event_type"].str.upper().str.contains(base[typ]), "event_time"]
        d = (t - g["zamkniecie"].median()).abs()
        if len(d) and d.min() < pd.Timedelta(days=2):
            times[ev] = t[d.idxmin()]
    C["publikacja"] = C["event"].map(times)
    print("publikacje bez dopasowania:", sorted(set(C["event"]) - set(times))[:12], flush=True)
    C = C.dropna(subset=["publikacja"]).reset_index(drop=True)
    if os.path.exists(CON):
        C = C.merge(pd.read_parquet(CON)[["ticker", "cena"]], on="ticker", how="left")
    else:
        C["cena"] = np.nan
    miss = C.index[C["cena"].isna()]
    with ThreadPoolExecutor(5) as ex:
        C.loc[miss, "cena"] = list(ex.map(lambda i: price(C.at[i, "ticker"], C.at[i, "seria"], C.at[i, "publikacja"]), miss))
    C.to_parquet(CON, index=False)
    rows = []
    for (typ, ev), g in C.dropna(subset=["cena"]).groupby(["typ", "event"]):
        g = g.sort_values("prog").drop_duplicates("prog")
        if len(g) < 3:
            continue
        p, k = np.minimum.accumulate(g["cena"].to_numpy()), g["prog"].to_numpy()
        step = np.r_[np.diff(k), np.median(np.diff(k))]
        rows.append({"typ": typ, "event": ev, "publikacja": g["publikacja"].iloc[0], "odczyt": g["odczyt"].median(), "oczekiwane": k[0] + float((p * step).sum()), "progi": len(g), "p_min": float(p[-1]), "p_max": float(p[0])})
    U = pd.DataFrame(rows)
    U["zaskoczenie"] = U["odczyt"] - U["oczekiwane"]
    U.to_parquet(SUR, index=False)
    print(f"kontrakty z ceną: {C['cena'].notna().sum()} z {len(C)}"); print(U.groupby("typ")[["odczyt", "oczekiwane", "zaskoczenie", "progi", "p_max", "p_min"]].describe().T.loc[(slice(None), ["count", "mean", "std"]), :].round(3).to_string()); print(U.sort_values("publikacja").groupby("typ").tail(2).to_string())


if __name__ == "__main__":
    main()
