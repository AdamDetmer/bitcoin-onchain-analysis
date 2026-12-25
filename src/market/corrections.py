"""Poprawki danych źródłowych przed budową panelu: błędne ceny Yahoo i prawdziwe daty publikacji raportów CFTC (24.12.2026).

Uruchamiać po src.market.price, binance_klines, coinbase_premium i cftc_cot, a przed src.market.kimchi_premium i src.sentiment.panel (tak robi src.update_data). Ponowne uruchomienie nic nie zmienia.
Prognozy na żywo (osobne repo) tego kroku NIE używają: prerejestracja mówi o cenie z Yahoo.

1. Cena BTC (reguła ustalona przed przeliczeniem wyników):
   - dzień podejrzany: zwrot z Yahoo różni się od Binance o ponad 0,5 pkt proc., a Binance i Coinbase zgadzają się co do 0,2 pkt;
   - błędne jest zamknięcie dnia podejrzanego albo dnia przed nim: to, które odstaje od Coinbase o ponad 0,25% więcej niż zwykle
     (zwykle = mediana z poprzednich 15 dni; Yahoo to średnia z wielu giełd, więc w 2018-2019 stale różni się od Coinbase);
   - zamiast niego: zamknięcie z Coinbase (USD) razy ta zwykła różnica. Najwyższa i najniższa cena dnia są w razie potrzeby poszerzane.
   Dni, których Yahoo nie ma wcale, uzupełniamy świecą z Binance (wolumen pusty). Oryginał zostaje w btc_price_daily_yahoo.parquet.
2. Premia koreańska (kimchi) liczona była na cenie z Yahoo, więc przy pierwszym uruchomieniu przeliczamy ją w poprawionych dniach na nową cenę.
   Później src.market.kimchi_premium czyta już poprawioną cenę.
3. CFTC: raporty opóźnione przez zamknięcia rządu USA (2018/19, 2025) i atak na ION (2023) wchodzą w dniu prawdziwej publikacji.
   Źródło: cftc.gov, Historical Special Announcements i komunikat 7864-19. Rok 2025: harmonogram z 9.12.2025 (daty planowane). Rok 2019: CFTC
   podało pierwszą datę (1.02) i rytm wtorek + piątek, kolejne daty wyliczone z tej reguły.
SOPR i cena zrealizowana z BigQuery używają starej ceny; nie wchodzą do żadnego z trzech indeksów grup.

    python -m src.market.corrections
"""
import os

import numpy as np
import pandas as pd

M = os.path.join("data", "raw", "market")
PRICE, YAHOO = os.path.join(M, "btc_price_daily.parquet"), os.path.join(M, "btc_price_daily_yahoo.parquet")
KIMCHI, LOG = os.path.join(M, "kimchi_premium_daily.parquet"), os.path.join(M, "price_corrections.csv")
START = pd.Timestamp("2018-01-01")
RELEASED = {  # stan na dzień -> publikacja
    "2018-12-24": "2019-02-01", "2018-12-31": "2019-02-05", "2019-01-08": "2019-02-08", "2019-01-15": "2019-02-12", "2019-01-22": "2019-02-15",
    "2019-01-29": "2019-02-19", "2019-02-05": "2019-02-22", "2019-02-12": "2019-02-26", "2019-02-19": "2019-03-01", "2019-02-26": "2019-03-05",
    "2023-01-31": "2023-02-24", "2023-02-07": "2023-03-03", "2023-02-14": "2023-03-08", "2023-02-21": "2023-03-10", "2023-02-28": "2023-03-14",
    "2023-03-07": "2023-03-16", "2023-03-14": "2023-03-21",
    "2025-09-30": "2025-11-19", "2025-10-07": "2025-11-21", "2025-10-14": "2025-11-25", "2025-10-21": "2025-12-02", "2025-10-28": "2025-12-05",
    "2025-11-04": "2025-12-09", "2025-11-10": "2025-12-10", "2025-11-18": "2025-12-12", "2025-11-25": "2025-12-15", "2025-12-02": "2025-12-17",
    "2025-12-09": "2025-12-19", "2025-12-16": "2025-12-23", "2025-12-23": "2025-12-29"}


def candles() -> pd.DataFrame:
    """Dzienne świece Binance (doba UTC) i zamknięcie z Coinbase."""
    k = pd.read_parquet(os.path.join(M, "btc_5m.parquet"), columns=["ts", "open", "high", "low", "close"]).set_index("ts")
    g = k.groupby(k.index.normalize())
    b = pd.DataFrame({"open": g["open"].first(), "high": g["high"].max(), "low": g["low"].min()})
    last = k.loc[(k.index.hour == 23) & (k.index.minute == 55), "close"]
    b["Binance"] = last.rename(lambda t: t.normalize())
    c = pd.read_parquet(os.path.join(M, "coinbase_hourly.parquet")).set_index("ts")["close"]
    b["Coinbase"] = c[c.index.hour == 23].rename(lambda t: t.normalize())
    return b.asfreq("D")


def suspects(price: pd.Series, b: pd.DataFrame) -> pd.Series:
    """Dni, w których zwrot Yahoo przeczy dwóm zgodnym giełdom."""
    r = 100 * np.log(pd.DataFrame({"y": price, "b": b["Binance"], "c": b["Coinbase"]}).asfreq("D")).diff()
    s = ((r["y"] - r["b"]).abs() > 0.5) & ((r["b"] - r["c"]).abs() < 0.2)
    return s[s.index >= START]


def fix_price(y: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    b, d = candles(), y.set_index("date").asfreq("D")
    log = []
    for t in d.index[d["price"].isna() & b["Binance"].reindex(d.index).notna()]:
        d.loc[t, ["open", "high", "low", "price"]] = b.loc[t, ["open", "high", "low", "Binance"]].to_numpy()
        log.append((t, np.nan, d.loc[t, "price"], "brak dnia w Yahoo, świeca z Binance"))
    s = suspects(d["price"], b)
    gap = np.log(d["price"] / b["Coinbase"].reindex(d.index))
    usual = gap.shift(1).rolling(15, min_periods=5).median()
    odd = (gap - usual).abs() > 0.0025
    near = s | s.shift(-1, fill_value=False)
    for t in s.index[near & odd.reindex(s.index)]:
        new = float(b.loc[t, "Coinbase"] * np.exp(usual[t]))
        log.append((t, float(d.loc[t, "price"]), new, "zamknięcie Yahoo niezgodne z giełdami"))
        d.loc[t, "price"] = new
        d.loc[t, "high"], d.loc[t, "low"] = max(d.loc[t, "high"], new), min(d.loc[t, "low"], new)
    return d.reset_index(), pd.DataFrame(log, columns=["date", "yahoo", "po_poprawce", "powod"]).sort_values("date")


def cot_daily(weekly: pd.DataFrame) -> pd.DataFrame:
    from src.market.cftc_cot import to_daily
    real = pd.Series({pd.Timestamp(a): pd.Timestamp(b) for a, b in RELEASED.items()})
    missing = real.index.difference(weekly["report_date"])
    assert len(missing) == 0, f"brak raportów CFTC: {list(missing)}"
    w = weekly.assign(available_date=weekly["report_date"].map(real).fillna(weekly["available_date"])).sort_values("available_date")
    assert w["report_date"].is_monotonic_increasing and w["available_date"].is_unique
    return to_daily(w)


def main() -> None:
    cur = pd.read_parquet(PRICE)
    new, log = fix_price(cur)
    first = not os.path.exists(LOG)
    if len(log) and (first or not _applied(cur)):
        cur.to_parquet(YAHOO, index=False)
        new.to_parquet(PRICE, index=False)
        log.to_csv(LOG, index=False)
        f = log.dropna(subset=["yahoo"]).set_index("date")
        if first:
            k = pd.read_parquet(KIMCHI).set_index("date")
            i = f.index.intersection(k.index)
            k.loc[i, "kimchi_premium_pct"] = 100 * ((1 + k.loc[i, "kimchi_premium_pct"] / 100) * f.loc[i, "yahoo"] / f.loc[i, "po_poprawce"] - 1)
            k.reset_index().to_parquet(KIMCHI, index=False)
        b = candles()
        print(f"Poprawione zamknięcia: {len(f)}, uzupełnione dni: {log['yahoo'].isna().sum()}; w latach: {f.groupby(f.index.year).size().to_dict()}")
        print(f"Dni podejrzane przed: {int(suspects(cur.set_index('date')['price'], b).sum())}, po: {int(suspects(new.set_index('date')['price'], b).sum())}")
    else:
        print("Cena już poprawiona.")
    cot_daily(pd.read_parquet(os.path.join(M, "cftc_cot_weekly.parquet"))).to_parquet(os.path.join(M, "cftc_cot_daily.parquet"), index=False)
    print("CFTC: raporty w dniu prawdziwej publikacji.")


def _applied(cur: pd.DataFrame) -> bool:
    old = pd.read_csv(LOG, parse_dates=["date"]).set_index("date")["po_poprawce"]
    p = cur.set_index("date")["price"].reindex(old.index)
    return bool(np.allclose(p, old, rtol=1e-9))


if __name__ == "__main__":
    main()
