"""Czy Bitcoin reaguje na ogłoszenia Binance o nowych i usuwanych monetach (trzecia lista pomysłów, pkt 13). Opis, nie test hipotezy.

Dokładny czas ogłoszenia bierzemy z oficjalnego kanału Binance na Telegramie. Usuwana moneta służy jako kontrola: jeśli metoda działa, jej cena
powinna spaść od razu po ogłoszeniu. Włamania sprawdzono już wcześniej (src.meta_risk.social_shock: 926 wiadomości, bez wpływu na zmienność BTC).

USTALONE PRZED URUCHOMIENIEM (31.12.2026):
  - nowe monety: wpisy zaczynające się od "Binance Will List"; usuwane: "Binance Will Delist" z rynku kasowego (bez wpisów o margin, futures,
    tokenach lewarowanych, parach jednej waluty i stablecoinach); od 2018 r.;
  - BTC: zmienność z trzech świec 5-minutowych od ogłoszenia podzielona przez medianę z tej samej godziny UTC w 20 poprzednich dniach; mediana
    i przedział 99%. "Rusza Bitcoina" = cały przedział powyżej 1. Do tego średni zwrot w 15 minut i w godzinę minus tło, przedział 90%;
  - usuwane monety: świece 1-minutowe z archiwum Binance, zwrot minus zwrot BTC od ogłoszenia do +5, +30 i +240 minut oraz w 30 minutach przed
    ogłoszeniem; mediana po ogłoszeniach (najpierw średnia monet z jednego ogłoszenia).
POPRAWKA PO PIERWSZYM URUCHOMIENIU (31.12.2026): tło tylko z dni tego samego typu (robocze albo weekend), bo ogłoszenia prawie zawsze wychodzą
w dni robocze, a w weekendy zmienność jest niższa. Z tłem ze wszystkich dni usuwanie monet "ruszało" BTC (1,52, przedział 1,11-2,01); z właściwym
tłem już nie. Stary wynik zostaje w pliku jako `zmiennosc_x_wszystkie_dni`.

Zastrzeżenie: wpis na Telegramie może się pojawić później niż ten sam tekst na stronie Binance. Wtedy część spadku wypada przed "ogłoszeniem".

Uruchomienie z katalogu głównego repo (ok. 1 min, bez klucza):
    python -m src.meta_risk.binance_announcements
Wynik: data/processed/events/binance_announcements.json, binance_delisting_path.parquet
"""
from __future__ import annotations

import io
import json
import os
import re
import zipfile
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import requests

from src.meta_risk.other_releases import Candles, ci

URL = "https://data.binance.vision/data/spot/daily/klines/{s}/1m/{s}-1m-{d:%Y-%m-%d}.zip"
OUT = os.path.join("data", "processed", "events", "binance_announcements.json")
PATH = os.path.join("data", "processed", "events", "binance_delisting_path.parquet")
NOT_SPOT = re.compile(r"margin|futures|leveraged|zar |stablecoin|usds\b|usdp|susd|options|rebranding|bchsv", re.I)
HORIZONS = (5, 30, 240)


def announcements() -> pd.DataFrame:
    d = pd.read_parquet("data/raw/events/telegram_posts.parquet", columns=["time", "channel", "text"])
    d = d[(d["channel"] == "binance_announcements") & (d["time"] >= "2018-01-01")]
    t = d["text"].fillna("").str.split("\n").str[0].str.strip()
    kind = np.select([t.str.match(r"(?i)binance will list "), t.str.match(r"(?i)binance will delist ")], ["nowa", "usuwana"], "")
    d = pd.DataFrame({"czas": d["time"].to_numpy(), "tytul": t.to_numpy(), "rodzaj": kind}).query("rodzaj != ''")
    d = d[~d["tytul"].str.contains(NOT_SPOT)]
    return d.drop_duplicates("tytul").sort_values("czas").reset_index(drop=True)


def tokens(title: str) -> list[str]:
    body = re.split(r"(?i)\s+on\s+20", re.sub(r"(?i)^binance will delist\s+", "", title))[0]
    return [x for x in re.findall(r"\b[A-Z0-9]{1,10}\b", re.sub(r"[a-z]\w*|\w*[a-z]\w*", " ", body)) if not x.isdigit()]


def minutes(symbol: str, t: pd.Timestamp) -> pd.Series | None:
    """Ceny zamknięcia co minutę z dnia ogłoszenia i sąsiednich, jeśli okno wychodzi poza dobę."""
    parts = []
    for day in pd.date_range((t - pd.Timedelta(minutes=35)).normalize(), (t + pd.Timedelta(minutes=245)).normalize(), freq="D"):
        r = requests.get(URL.format(s=symbol, d=day), timeout=60)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(r.content)) as z:
            k = pd.read_csv(z.open(z.namelist()[0]), header=None, usecols=[0, 4])
        k = k[pd.to_numeric(k[0], errors="coerce").notna()].astype(float)
        unit = "us" if k[0].iloc[0] > 1e14 else "ms"
        parts.append(pd.Series(k[4].to_numpy(), index=pd.to_datetime(k[0].astype("int64"), unit=unit)))
    return np.log(pd.concat(parts)).resample("1min").last().ffill()


def path(job: tuple[int, str, pd.Timestamp]) -> pd.DataFrame | None:
    i, sym, t = job
    s, b = minutes(sym + "USDT", t), minutes("BTCUSDT", t)
    if s is None or b is None:
        return None
    m0 = t.floor("1min") - pd.Timedelta(minutes=1)                  # ostatnia pełna minuta przed wpisem
    x = 100 * (s - b).reindex(pd.date_range(m0 - pd.Timedelta(minutes=30), m0 + pd.Timedelta(minutes=240), freq="1min"))
    if x.isna().mean() > .1:
        return None
    return pd.DataFrame({"ogloszenie": i, "moneta": sym, "minuta": np.arange(-30, 241), "zwrot": (x - x.iloc[30]).to_numpy()})


def main() -> None:
    A, C = announcements(), Candles()
    rows = []
    for r in A.itertuples():
        t = r.czas.floor("5min")
        days = [t - pd.Timedelta(days=k) for k in range(1, 85)]
        same = [d for d in days if (d.dayofweek < 5) == (t.dayofweek < 5)][:20]
        bg = np.array([(*C.at(d), C.at(d, 12)[0]) for d in same], float)
        old = np.array([C.at(d)[1] for d in days[:20]], float)
        bg, now = bg[np.isfinite(bg).all(axis=1)], (*C.at(t), C.at(t, 12)[0])
        if len(bg) >= 10 and np.isfinite(now).all():
            rows.append({"rodzaj": r.rodzaj, "zmiennosc_x": now[1] / np.median(bg[:, 1]), "stare": now[1] / np.nanmedian(old), "zwrot_15m": now[0] - bg[:, 0].mean(), "zwrot_1h": now[2] - bg[:, 2].mean()})
    B, btc = pd.DataFrame(rows), []
    for name, g in B.groupby("rodzaj"):
        o = {"rodzaj": name, "n": len(g), "zmiennosc_x": float(g["zmiennosc_x"].median()), "zmiennosc_ci": ci(g["zmiennosc_x"].to_numpy(), .99)}
        o["rusza"] = o["zmiennosc_ci"][0] > 1
        o["zmiennosc_x_wszystkie_dni"] = {"mediana": float(g["stare"].median()), "ci": ci(g["stare"].to_numpy(), .99)}
        for k in ("zwrot_15m", "zwrot_1h"):
            o[k], o[k + "_ci"] = float(g[k].mean()), ci(g[k].to_numpy(), .90, np.mean)
        btc.append(o)
    jobs = [(i, s, r.czas) for i, r in A[A["rodzaj"] == "usuwana"].iterrows() for s in tokens(r.tytul)]
    with ThreadPoolExecutor(8) as ex:
        got = [p for p in ex.map(path, jobs) if p is not None]
    P = pd.concat(got, ignore_index=True)
    M = P.groupby(["ogloszenie", "minuta"])["zwrot"].mean().unstack()
    M.median().rename("mediana").reset_index().assign(q25=M.quantile(.25).to_numpy(), q75=M.quantile(.75).to_numpy()).to_parquet(PATH, index=False)
    own = {"ogloszen": len(M), "monet": len(got), "szukanych_monet": len(jobs), "przed_30min": {"mediana": float(-M[-30].median()), "ci": ci(-M[-30].to_numpy(), .90)}}
    for h in HORIZONS:
        own[f"po_{h}min"] = {"mediana": float(M[h].median()), "ci": ci(M[h].to_numpy(), .90), "spadki_proc": float(100 * (M[h] < 0).mean())}
    own["minuta_polowy_spadku_przed_wpisem"] = int(M.median().loc[-30:0].sub(M[-30].median() / 2).lt(0).idxmax())
    res = {"btc": btc, "usuwane_monety_minus_btc": own}
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
