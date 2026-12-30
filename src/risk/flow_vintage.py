"""Czy H8 zależy od tego, że Coin Metrics poprawia przepływy na giełdy po fakcie (wynik kontroli danych, src.summary.input_check).

Porównanie pliku pobranego ok. 20.12.2026 z pobranym 30.12.2026: dni starsze niż 10 dni są takie same, a świeże się zmieniają (17.12: -714 -> -98 339 BTC).
Panel zna więc w ocenie historycznej wartości ostateczne, których tego dnia jeszcze nie było. Test o dzień (src.risk.publication_lags) tego nie łapie.

USTALONE PRZED URUCHOMIENIEM (30.12.2026), H8 vs HAR + rynek, łączna strata FZ0 po 11.01.2024, DM jednostronny:
  główny:     przepływy na giełdy opóźnione o 10 dni (wtedy są już ostateczne), pozostałe dane z blockchaina i ETF-y o dzień;
              wynik "nie zależy od poprawek", gdy p < 0,05 i zostaje co najmniej połowa z -2,02%;
  pomocniczo: samo opóźnienie przepływów o 10 dni; przepływy usunięte z indeksu wielorybów.
To test odporności H8, nie nowa hipoteza.

    python -m src.risk.flow_vintage [--jobs 3]      (CPU, ok. 1 min)
Wynik: data/processed/risk/flow_vintage.json
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.risk.measure_checks import run
from src.risk.publication_lags import late

OUT = os.path.join("data", "processed", "risk", "flow_vintage.json")
COL, DAYS = "ex_netflow_btc", 10


def shifted(panel: pd.DataFrame, k: int | None) -> pd.DataFrame:
    q = panel.set_index("date").asfreq("D")
    q[COL] = q[COL].shift(k) if k else np.nan
    return q.reset_index()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=3)
    a = ap.parse_args()
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    MAIN = "przepływy po 10 dniach, reszta po dniu"
    V = {"praca": p, MAIN: shifted(late(p), DAYS - 1), "tylko przepływy po 10 dniach": shifted(p, DAYS), "bez przepływów na giełdy": shifted(p, None)}   # late() przesuwa już o 1
    res = Parallel(n_jobs=a.jobs)(delayed(run)(k, v) for k, v in V.items())
    T = pd.DataFrame([{"wariant": n, "okres": per, "test": "główny" if (n == MAIN and per == "po ETF") else "", **v} for n, s, _ in res for per, v in s.items()])
    pd.set_option("display.width", 200)
    print(T.round(4).to_string(index=False))
    json.dump({"tests": T.to_dict("records")}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
