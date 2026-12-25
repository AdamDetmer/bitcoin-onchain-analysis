"""Czy H8 zależy od źródła ceny? Yahoo wobec cen z giełd (sprawdzenie dodane po znalezieniu błędów w danych, 24.12.2026).

Przy okazji src.risk.intraday_windows wyszło, że zwroty dzienne z Yahoo (używane w całej pracy) różnią się w pojedyncze dni od zwrotów z Binance
i Coinbase, które są ze sobą zgodne (np. 14.12.2021: -0,3% wobec +3,45%). Po ETF-ach różnice są małe, ale model uczy się na danych od 2018 r.

USTALONE PRZED URUCHOMIENIEM TEGO SKRYPTU (wiedzieliśmy już, że na zwrotach z Binance przy wejściach z Yahoo wychodzi ok. -1,5%, p = 0,04):
  - błąd Yahoo = zwrot różni się od Binance o ponad 0,5 pkt proc., a Binance i Coinbase różnią się od siebie o mniej niż 0,2 pkt;
  - wariant główny: wszystkie zmienne z ceny (zwrot, zakres dnia, wolumen) i prognozowany zwrot z Binance, H8 vs HAR + rynek po 11.01.2024,
    DM jednostronny, p < 0,05;
  - pomocniczo: Yahoo z podmienionymi tylko błędnymi dniami (dziś: cena w całej pracy); zwrot z Coinbase (USD).
Model z prerejestracji testu na żywo zostaje przy Yahoo.

Od wieczora 24.12.2026 panel ma już poprawioną cenę (src.market.corrections), więc wariant „Yahoo z błędami” odtwarza stan wcześniejszy z pliku
btc_price_daily_yahoo.parquet. Reguła i wariant główny (Binance) bez zmian. Wynik sprzed zmiany panelu: -1,14%, p = 0,073.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.risk.price_source [--jobs 4]
Wynik: data/processed/risk/price_source.json, price_errors.csv
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.risk.measure_checks import CANDLE, ny_days, run

OUT = os.path.join("data", "processed", "risk")


def closes() -> pd.DataFrame:
    """Ceny zamknięcia doby UTC: Binance (świeca 23:55) i Coinbase (godzina 23)."""
    k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]).set_index("ts")["close"]
    c = pd.read_parquet("data/raw/market/coinbase_hourly.parquet").set_index("ts")["close"]
    k, c = k[(k.index.hour == 23) & (k.index.minute == 55)], c[c.index.hour == 23]
    return pd.DataFrame({"Binance": k.rename(lambda t: t.normalize()), "Coinbase": c.rename(lambda t: t.normalize())}).asfreq("D")


def yahoo_raw() -> pd.DataFrame:
    """Zwrot i zakres dnia z niepoprawionego pliku Yahoo (ze zwrotem dwudniowym po brakującym dniu, jak w dawnym panelu)."""
    d = pd.read_parquet("data/raw/market/btc_price_daily_yahoo.parquet").set_index("date").sort_index()
    return pd.DataFrame({"log_return": np.log(d["price"]).diff(), "range_vol": np.log(d["high"] / d["low"])})


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=4)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").set_index("date")
    r = np.log(closes()).diff()
    y = yahoo_raw()
    E = pd.DataFrame({"Yahoo": y["log_return"], **{c: r[c] for c in r}}).loc["2018-01-01":] * 100
    bad = E[((E["Yahoo"] - E["Binance"]).abs() > 0.5) & ((E["Binance"] - E["Coinbase"]).abs() < 0.2)]
    bad.round(3).rename_axis("date").to_csv(os.path.join(OUT, "price_errors.csv"))
    print("błędne dni Yahoo w latach:", bad.groupby(bad.index.year).size().to_dict(), "| dni z różnicą > 0,5 bez rozstrzygnięcia:", int(((E["Yahoo"] - E["Binance"]).abs() > 0.5).sum() - len(bad)))
    B = ny_days(0).shift(-1, freq="D")                                              # doba 0-24 UTC oznaczona własną datą
    cols = [c for c in CANDLE if c in panel and c in B]
    full, old, cb = panel.copy(), panel.copy(), panel.copy()
    full[cols] = B.reindex(panel.index)[cols].combine_first(panel[cols])
    old[["log_return", "range_vol"]] = y[["log_return", "range_vol"]].reindex(old.index)
    cb["log_return"] = r["Coinbase"].reindex(panel.index).fillna(panel["log_return"])
    names = {"Yahoo z błędami (dawniej)": old, "cena poprawiona (praca)": panel, "zwrot z Coinbase": cb, "Binance (wszystkie zmienne z ceny)": full}
    res = Parallel(n_jobs=a.jobs)(delayed(run)(k, p.reset_index()) for k, p in names.items())
    T = pd.DataFrame([{"wariant": n, "okres": per, "test": "główny" if (n.startswith("Binance") and per == "po ETF") else "", **v} for n, s, _ in res for per, v in s.items()])
    pd.set_option("display.width", 200)
    print("podmienione kolumny:", cols); print(T.round(3).to_string(index=False))
    json.dump({"tests": T.to_dict("records"), "bledne_dni": {str(k): int(v) for k, v in bad.groupby(bad.index.year).size().items()}, "max_blad_pkt": float((bad["Yahoo"] - bad["Binance"]).abs().max())},
              open(os.path.join(OUT, "price_source.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
