"""Świece jednosekundowe BTCUSDT (Binance, rynek kasowy) wokół publikacji CPI, NFP i decyzji Fed (trzecia lista pomysłów, pkt 10).

Źródło: publiczne archiwum data.binance.vision (pliki dzienne, bez klucza, ok. 2 MB na dzień). Z każdego dnia zostawiamy tylko okno od -15 do +60 minut wokół
zdarzenia, a pobranego pliku nie zapisujemy. Kontrola: ta sama godzina w Nowym Jorku 7 dni wcześniej.
Godziny zdarzeń: data/processed/events/macro_5m.parquet (src.meta_risk.event_shock).

Uruchomienie z katalogu głównego repo (ok. 3-5 min, wznawialne):
    python -m src.market.btc_1s_events
Wynik: data/raw/market/btc_1s_events.parquet (zdarzenie, sekunda względem publikacji, cena zamknięcia, liczba transakcji)
"""
import io
import os
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import requests

URL = "https://data.binance.vision/data/spot/daily/klines/BTCUSDT/1s/BTCUSDT-1s-{:%Y-%m-%d}.zip"
OUT = os.path.join("data", "raw", "market", "btc_1s_events.parquet")
BEFORE, AFTER = 15 * 60, 60 * 60
TYPES = ("cpi", "nfp", "fomc")


def events() -> pd.DataFrame:
    e = pd.read_parquet("data/processed/events/macro_5m.parquet", columns=["event_type", "event_time"])
    e = e[e["event_type"].isin(TYPES)].assign(t=lambda d: pd.to_datetime(d["event_time"])).drop_duplicates(["event_type", "t"])[["event_type", "t"]]
    ny = e["t"].dt.tz_localize("UTC").dt.tz_convert("America/New_York").dt.tz_localize(None)
    ctl = e.assign(t=(ny - pd.Timedelta(days=7)).dt.tz_localize("America/New_York").dt.tz_convert("UTC").dt.tz_localize(None))
    return pd.concat([e.assign(kontrola=False, zdarzenie=e["t"]), ctl.assign(kontrola=True, zdarzenie=e["t"])], ignore_index=True)


def fetch(day: pd.Timestamp, ev: pd.DataFrame) -> tuple[pd.Timestamp, list[pd.DataFrame] | None]:
    for k in range(5):
        try:
            r = requests.get(URL.format(day), timeout=90)
        except requests.RequestException:
            time.sleep(5 * (k + 1))
            continue
        if r.status_code == 404:
            return day, None
        if r.status_code == 200:
            break
        time.sleep(5 * (k + 1))
    else:
        raise RuntimeError(f"nie udało się pobrać {day:%Y-%m-%d}")
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        d = pd.read_csv(z.open(z.namelist()[0]), header=None, usecols=[0, 4, 8], names=range(12))
    ms = d[0].to_numpy()
    sec = ms // (10 ** 6 if ms[0] > 10 ** 14 else 10 ** 3)                                 # od 2025 r. znaczniki w mikrosekundach
    out = []
    for x in ev.itertuples():
        s = sec - int(x.t.timestamp())
        m = (s >= -BEFORE) & (s < AFTER)
        out.append(pd.DataFrame({"typ": x.event_type, "zdarzenie": x.zdarzenie, "kontrola": x.kontrola, "s": s[m].astype("int16"), "cena": d.loc[m, 4].to_numpy(), "transakcje": d.loc[m, 8].to_numpy().astype("int32")}))
    return day, out


def main() -> None:
    E = events()
    old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
    if old is not None:
        done = set(map(tuple, old[["typ", "zdarzenie", "kontrola"]].drop_duplicates().to_numpy()))
        E = E[[(a, b, c) not in done for a, b, c in zip(E["event_type"], E["zdarzenie"], E["kontrola"])]]
    days = list(E.groupby(E["t"].dt.normalize()))
    print(f"do pobrania: {len(days)} dni, {len(E)} okien", flush=True)
    parts, missing = [] if old is None else [old], []
    with ThreadPoolExecutor(8) as ex:
        for i, (day, res) in enumerate(ex.map(lambda x: fetch(*x), days), 1):
            missing += [f"{day:%Y-%m-%d}"] if res is None else []
            parts += res or []
            if i % 100 == 0 or i == len(days):
                pd.concat(parts, ignore_index=True).to_parquet(OUT, index=False)
                print(f"{i}/{len(days)}", flush=True)
    D = pd.read_parquet(OUT)
    n = D.groupby(["typ", "kontrola", "zdarzenie"]).size()
    print(n.groupby(level=[0, 1]).agg(["size", "min", "median"]).to_string(), "\nbrak pliku:", missing)


if __name__ == "__main__":
    main()
