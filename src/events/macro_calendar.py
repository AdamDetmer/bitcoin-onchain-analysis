"""Kalendarz publikacji danych makro z USA (od 2010) - zdarzenia do analizy typu event study.

Daty publikacji bierzemy z ALFRED (archiwum wersji danych FRED, Rezerwa Federalna z St. Louis):
każda wersja szeregu ma datę, w której ukazała się. Wersja, która DODAJE nowy okres danych,
to publikacja; wersje bez nowego okresu to korekty (np. roczna zmiana czynników sezonowych) - pomijamy.
Przy okazji zapisujemy wartość z pierwszej publikacji (tę, którą rynek zobaczył tego dnia).

Szeregi:
- CPIAUCSL - inflacja CPI (zmiana m/m z pierwszej publikacji, %),
- PAYEMS   - zatrudnienie poza rolnictwem, NFP (zmiana m/m, tys. etatów),
- PCEPI    - inflacja PCE (preferowana przez Fed),
- GDPC1    - realny PKB (kwartalnie, zmiana k/k w % - wstępny odczyt).

Daty FOMC są osobno (src/text/fomc.py). Brak tu prognoz konsensusu (płatne), więc
"zaskoczenie" liczymy później jako odchylenie od średniej z poprzednich odczytów.

Uruchomienie z katalogu głównego repo (pierwszy raz ok. 10 minut, potem tylko nowe wersje):
    python -m src.events.macro_calendar
"""
import io
import os
import re
import time

import pandas as pd
import requests

SERIES = {"CPIAUCSL": "cpi", "PAYEMS": "nfp", "PCEPI": "pce", "GDPC1": "gdp"}
START = "2010-01-01"
LIST_URL = "https://alfred.stlouisfed.org/series/downloaddata"
CSV_URL = "https://alfred.stlouisfed.org/graph/alfredgraph.csv"
CACHE_DIR = os.path.join("data", "raw", "events", "alfred_vintages")
OUT_PATH = os.path.join("data", "raw", "events", "macro_releases.parquet")
PAUSE_S = 0.5


def _get(url: str, params: dict) -> str:
    for attempt in range(1, 6):
        try:
            resp = requests.get(url, params=params, timeout=60)
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
            time.sleep(15 * attempt)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            time.sleep(15 * attempt)
            continue
        resp.raise_for_status()
        time.sleep(PAUSE_S)
        return resp.text
    raise RuntimeError(f"ALFRED: nie udało się pobrać {url} {params}")


def vintage_dates(sid: str) -> list[str]:
    html = _get(LIST_URL, {"seid": sid})
    return sorted(d for d in set(re.findall(r"(\d{4}-\d\d-\d\d)", html)) if d >= START)


def vintage_tail(sid: str, vintage: str) -> dict:
    """Ostatnie dwa okresy szeregu w danej wersji (do zmiany m/m z pierwszego odczytu)."""
    text = _get(CSV_URL, {"id": sid, "vintage_date": vintage, "cosd": "2008-01-01"})
    df = pd.read_csv(io.StringIO(text))
    df.columns = ["period", "value"]
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna()
    last, prev = df.iloc[-1], df.iloc[-2]
    return {"vintage": vintage, "period": last["period"], "value": float(last["value"]),
            "prev_value": float(prev["value"])}


def series_releases(sid: str) -> pd.DataFrame:
    os.makedirs(CACHE_DIR, exist_ok=True)
    path = os.path.join(CACHE_DIR, f"{sid}.parquet")
    cached = pd.read_parquet(path) if os.path.exists(path) else pd.DataFrame(columns=["vintage"])
    todo = [v for v in vintage_dates(sid) if v not in set(cached["vintage"])]
    if todo:
        new = pd.DataFrame([vintage_tail(sid, v) for v in todo])
        cached = pd.concat([cached, new], ignore_index=True).sort_values("vintage")
        cached.to_parquet(path, index=False)
    v = cached.sort_values("vintage").reset_index(drop=True)
    # publikacja = pierwsza wersja z nowym okresem danych
    is_release = v["period"] != v["period"].shift()
    rel = v[is_release].copy()
    rel["series"] = SERIES[sid]
    if sid == "PAYEMS":
        rel["first_print"] = rel["value"] - rel["prev_value"]                 # tys. etatów
    else:
        rel["first_print"] = 100 * (rel["value"] / rel["prev_value"] - 1)     # % m/m (PKB: k/k)
    print(f"{sid}: {len(v)} wersji, {len(rel)} publikacji")
    return rel.rename(columns={"vintage": "date"})[["date", "series", "period", "first_print"]]


def build() -> pd.DataFrame:
    df = pd.concat([series_releases(s) for s in SERIES], ignore_index=True)
    df["date"] = pd.to_datetime(df["date"])
    df["period"] = pd.to_datetime(df["period"])
    # "zaskoczenie" bez konsensusu: odchylenie od średniej z 6 poprzednich odczytów danego szeregu
    df = df.sort_values(["series", "date"])
    df["surprise_proxy"] = df.groupby("series")["first_print"].transform(
        lambda s: s - s.shift().rolling(6, min_periods=3).mean())
    return df.sort_values("date").reset_index(drop=True)


def daily_flags(releases: pd.DataFrame) -> pd.DataFrame:
    """Dzienne flagi do panelu: 1 w dniu publikacji danego szeregu."""
    flags = releases.assign(v=1).pivot_table(index="date", columns="series", values="v", aggfunc="max")
    flags.columns = [f"release_{c}" for c in flags.columns]
    days = pd.date_range(START, pd.Timestamp.today().normalize(), freq="D")
    flags = flags.reindex(days, fill_value=0).fillna(0).astype("int8")
    flags["release_any"] = flags.max(axis=1)
    flags.index.name = "date"
    return flags.reset_index()


def main() -> None:
    rel = build()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    rel.to_parquet(OUT_PATH, index=False)
    flags = daily_flags(rel)
    flags.to_parquet(OUT_PATH.replace(".parquet", "_daily.parquet"), index=False)
    print(f"Zapisano {len(rel)} publikacji ({rel['date'].min():%Y-%m-%d} - {rel['date'].max():%Y-%m-%d}) -> {OUT_PATH}")
    print(rel.groupby("series").size().to_string())


if __name__ == "__main__":
    main()
