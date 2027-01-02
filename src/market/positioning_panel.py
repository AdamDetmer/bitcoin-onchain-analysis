"""Pozycje dużych traderów i wszystkich kont na wielu monetach (Binance, kontrakty USDT-M) - dane do testu z thesis/raport/plan_testu_wielu_monet.md.

Lista monet jest ustalona z góry: kontrakty USDT notowane 10.01.2022 (137 symboli) bez BTC, ETH i SOL (były już badane) oraz bez BTCDOM i DEFI
(to indeksy, nie monety). Monety później wycofane ZOSTAJĄ (42 symbole z pełnej listy, w tym DEFI), żeby wynik nie dotyczył tylko tych, które przetrwały.

Źródło: publiczne archiwum data.binance.vision, bez klucza.
  metrics/<symbol>.parquet - wiersz = dzień UTC: średnie geometryczne z odczytów co 5 minut (jak dla BTC w src.market.binance_futures) i otwarte pozycje na
                             koniec dnia. Od 12.2022, bo w 2022 r. Binance prawie nie publikowała pozycji największych traderów (żadnej monety).
                             Od 2024 r. wiersze w plikach nie są ułożone według czasu, więc najpierw je sortujemy.
  klines/<symbol>.parquet  - świece godzinowe od 01.2022 (zmienność i zwroty).
Gotowy plik monety nie jest pobierany drugi raz, więc przerwane pobieranie wznawia się samo.

    python -m src.market.positioning_panel [--threads 12] [--only klines|metrics]     (ok. 2-3 h, sieć, bez GPU)
Ten moduł niczego nie testuje: nie łączy pozycji ze zwrotami.
"""
from __future__ import annotations

import argparse
import io
import os
import re
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

import numpy as np
import pandas as pd
import requests

from src.market.binance_futures import METRIC_COLS, _read_csv

BASE = "https://data.binance.vision/"
LIST = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
OUT = os.path.join("data", "raw", "market", "positioning_panel")
START = {"metrics": "2022-12-01", "klines": "2022-01-01"}
END = "2026-12-31"
KLINE_COLS = ["open_time", "open", "high", "low", "close", "volume", "close_time", "quote_volume", "count", "taker_buy_volume", "taker_buy_quote_volume", "ignore"]
SYMBOLS = tuple(s + "USDT" for s in """1000SHIB 1000XEC 1INCH AAVE ADA AKRO ALGO ALICE ALPHA ANKR ANT AR ARPA ATA ATOM AUDIO AVAX AXS BAKE BAL BAND BAT BCH BEL BLZ BNB BTCST BTS BTT C98
CELO CELR CHR CHZ COMP COTI CRV CTK CTSI CVC DASH DENT DGB DODO DOGE DOT DUSK DYDX EGLD ENJ ENS EOS ETC FIL FLM FTM GALA GRT GTC HBAR HNT HOT ICX IOST
IOTA IOTX KAVA KEEP KLAY KNC KSM LINA LINK LIT LPT LRC LTC LUNA MANA MASK MATIC MKR MTL NEAR NEO NKN NU OCEAN OGN OMG ONE ONT PEOPLE QTUM RAY REEF REN
RLC ROSE RSR RUNE RVN SAND SC SFP SKL SNX SRM STMX STORJ SUSHI SXP THETA TLM TOMO TRB TRX UNFI UNI VET WAVES XEM XLM XMR XRP XTZ YFI YFII ZEC ZEN ZIL
ZRX""".split())


def _session(threads: int) -> requests.Session:
    s = requests.Session()
    s.mount("https://", requests.adapters.HTTPAdapter(pool_maxsize=threads))
    return s


def _get(s: requests.Session, url: str) -> bytes | None:
    """Treść pliku; None = nie ma go w archiwum (404). Inne błędy: ponawiamy, a potem przerywamy, żeby brak nie udawał luki w danych."""
    for i in range(7):
        try:
            r = s.get(url, timeout=40)
            if r.status_code == 404:
                return None
            if r.ok:
                return r.content
        except requests.RequestException:
            pass
        time.sleep(min(2 ** i, 30))
    raise RuntimeError(f"nie udało się pobrać {url}")


def keys(s: requests.Session, prefix: str) -> list[str]:
    out, marker = [], ""
    while True:
        x = _get(s, f"{LIST}?prefix={quote(prefix)}&marker={quote(marker)}").decode()
        k = re.findall(r"<Key>([^<]+)</Key>", x)
        out += [a for a in k if a.endswith(".zip")]
        if "<IsTruncated>true" not in x or not k:
            return out
        marker = k[-1]


def _text(s: requests.Session, key: str) -> str | None:
    for _ in range(4):
        b = _get(s, BASE + key)
        if b is None:
            return None
        try:
            z = zipfile.ZipFile(io.BytesIO(b))
            return z.read(z.namelist()[0]).decode()
        except zipfile.BadZipFile:
            time.sleep(3)
    raise RuntimeError(f"uszkodzony plik {key}")


def metrics_row(text: str, day: str) -> dict:
    """Jeden dzień jednej monety. Zera i puste pola to przerwy w zapisie, nie wartości."""
    df = _read_csv(text, METRIC_COLS)
    t = pd.to_datetime(df["create_time"])
    df = df.assign(_t=t).sort_values("_t", kind="stable").drop_duplicates("_t", keep="last")
    num = df[METRIC_COLS[2:]].apply(pd.to_numeric, errors="coerce")
    num = num.mask(num <= 0)
    g = lambda c: float(np.exp(np.log(num[c]).mean())) if num[c].notna().any() else np.nan
    last = lambda c: float(num[c].dropna().iloc[-1]) if num[c].notna().any() else np.nan
    return {"date": pd.Timestamp(day), "top_pos_ls": g("sum_toptrader_long_short_ratio"), "top_acc_ls": g("count_toptrader_long_short_ratio"), "all_acc_ls": g("count_long_short_ratio"),
            "taker_ls": g("sum_taker_long_short_vol_ratio"), "oi": last("sum_open_interest"), "oi_usd": last("sum_open_interest_value"),
            "n_top": int(num["sum_toptrader_long_short_ratio"].notna().sum()), "n_all": int(num["count_long_short_ratio"].notna().sum()), "n_oi": int(num["sum_open_interest"].notna().sum())}


def _save(df: pd.DataFrame, path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    df.to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)


def fetch_metrics(s, ex, sym: str) -> pd.DataFrame:
    day = lambda k: k[-14:-4]
    K = [k for k in keys(s, f"data/futures/um/daily/metrics/{sym}/") if START["metrics"] <= day(k) <= END]
    rows = [metrics_row(t, day(k)) for k, t in zip(K, ex.map(lambda k: _text(s, k), K)) if t]
    return pd.DataFrame(rows).sort_values("date").reset_index(drop=True) if rows else pd.DataFrame(columns=["date"])


def _klines(texts) -> pd.DataFrame:
    parts = []
    for t in texts:
        if t:
            d = _read_csv(t, KLINE_COLS).iloc[:, :12]
            d.columns = KLINE_COLS
            parts.append(d.drop(columns=["close_time", "ignore"]).apply(pd.to_numeric, errors="coerce"))
    if not parts:
        return pd.DataFrame(columns=["open_time"])
    d = pd.concat(parts, ignore_index=True)
    d["open_time"] = pd.to_datetime(d["open_time"], unit="ms")
    return d


def short_days(d: pd.DataFrame) -> list[str]:
    """Dni między pierwszą a ostatnią świecą, w których jest mniej niż 24 godziny (bez dnia pierwszego i ostatniego)."""
    n = d.groupby(d["open_time"].dt.normalize()).size()
    n = n.reindex(pd.date_range(n.index[0], n.index[-1]), fill_value=0).iloc[1:-1]
    return [f"{x:%Y-%m-%d}" for x in n.index[n < 24]]


def fill_klines(s, ex, sym: str, d: pd.DataFrame) -> pd.DataFrame:
    """Dziury w plikach miesięcznych (np. 26-28.02 i 1-2.04.2022 dla 45 monet) uzupełniamy z plików dziennych, jeśli tam są."""
    need = set(short_days(d)) if len(d) else set()
    if not need:
        return d
    K = [k for k in keys(s, f"data/futures/um/daily/klines/{sym}/1h/") if k[-14:-4] in need]
    return _tidy(pd.concat([d, _klines(ex.map(lambda k: _text(s, k), K))], ignore_index=True)) if K else d


def _tidy(d: pd.DataFrame) -> pd.DataFrame:
    return d.drop_duplicates("open_time").sort_values("open_time").reset_index(drop=True)


def fetch_klines(s, ex, sym: str) -> pd.DataFrame:
    P = f"data/futures/um/monthly/klines/{sym}/1h/"
    K = [k for k in keys(s, P) if START["klines"][:7] <= k[-11:-4] <= END[:7]]
    have = {k[-11:-4] for k in K}
    # ostatni miesiąc bywa jeszcze bez pliku miesięcznego: bierzemy pliki dzienne
    D = [] if END[:7] in have else [k for k in keys(s, f"data/futures/um/daily/klines/{sym}/1h/{sym}-1h-{END[:7]}") if k[-14:-4] <= END]
    d = _klines(ex.map(lambda k: _text(s, k), K + D))
    return fill_klines(s, ex, sym, _tidy(d)) if len(d) else d


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--only", choices=["klines", "metrics"])
    a = ap.parse_args()
    s, t0, bad = _session(a.threads), time.time(), []
    with ThreadPoolExecutor(a.threads) as ex:
        for kind, fetch in (("klines", fetch_klines), ("metrics", fetch_metrics)):
            if a.only and a.only != kind:
                continue
            for i, sym in enumerate(SYMBOLS, 1):
                path = os.path.join(OUT, kind, f"{sym}.parquet")
                if os.path.exists(path):
                    continue
                try:
                    d = fetch(s, ex, sym)
                except Exception as e:                     # inne monety pobieramy dalej; brakującą dobierze kolejne uruchomienie
                    bad.append(f"{kind}/{sym}: {e}")
                    print("BŁĄD", bad[-1], flush=True)
                    continue
                _save(d, path)
                print(f"{kind} {i}/{len(SYMBOLS)} {sym}: {len(d)} wierszy, {d.iloc[0, 0] if len(d) else '-'} - {d.iloc[-1, 0] if len(d) else '-'}, {(time.time() - t0) / 60:.0f} min", flush=True)
    print("KONIEC, błędy:", len(bad), flush=True)
    if bad:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
