"""H8 z prawdziwymi datami publikacji danych (pomysł 35a z drugiej listy, dopełnienie src.sentiment.point_in_time).

Dwa miejsca, w których panel zna dane wcześniej, niż były dostępne:
  1. Raport CFTC wchodzi do panelu zawsze 3 dni po wtorku. Po zamknięciu rządu USA (XII 2018, X-XI 2025) i po ataku na ION (II 2023)
     raporty wychodziły z opóźnieniem do 47 dni. Prawdziwe daty: src.market.corrections (od wieczora 24.12.2026 używa ich cały panel).
  2. Dane z blockchaina (saldo giełd, CDD, udział starych monet) i przepływy ETF za dzień t pojawiają się po północy UTC, a panel daje je w dniu t.

USTALONE PRZED URUCHOMIENIEM:
  główny:     CFTC w dniu prawdziwej publikacji, dane z blockchaina i ETF-y o dzień później; H8 vs HAR + rynek po 11.01.2024, DM jednostronny, p < 0,05;
  pomocniczo: sama poprawka CFTC; obie poprawki razem z ceną z Binance (src.risk.price_source).
Pierwszy przebieg, jeszcze na cenach Yahoo z błędami: -2,51%, p = 0,015.

    python -m src.risk.publication_lags [--jobs 5]      (CPU, ok. 1 min)
Wynik: data/processed/risk/publication_lags.json
"""
import argparse
import json
import os

import pandas as pd
from joblib import Parallel, delayed

from src.risk.measure_checks import CANDLE, ny_days, run

OUT = os.path.join("data", "processed", "risk", "publication_lags.json")
LATE = ["ex_netflow_btc", "cdd", "lth_spent_share", "etf_flow_total_musd"]


def cot_friday(panel: pd.DataFrame) -> pd.DataFrame:
    """Dawny panel: każdy raport CFTC w piątek, także te, które naprawdę wyszły później."""
    from src.market.cftc_cot import to_daily
    d, q = to_daily(pd.read_parquet("data/raw/market/cftc_cot_weekly.parquet")).set_index("date"), panel.set_index("date").copy()
    cols = [c for c in d if c in q]
    ch = (q["cot_assetmgr_net_pct"] - d["cot_assetmgr_net_pct"].reindex(q.index)).abs() > 1e-9
    print("dni ze zmienioną pozycją CFTC:", ch.groupby(ch.index.year).sum().loc[lambda x: x > 0].to_dict(), flush=True)
    q[cols] = d[cols].reindex(q.index)
    return q.reset_index()


def late(panel: pd.DataFrame) -> pd.DataFrame:
    q = panel.set_index("date").asfreq("D")
    q[LATE] = q[LATE].shift(1)
    return q.reset_index()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=5)
    a = ap.parse_args()
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    both, B = late(p), ny_days(0).shift(-1, freq="D")
    bn = both.set_index("date")
    cols = [c for c in CANDLE if c in bn and c in B]
    bn[cols] = B.reindex(bn.index)[cols].combine_first(bn[cols])
    V = {"CFTC zawsze w piątek (dawniej)": cot_friday(p), "CFTC w dniu publikacji (praca)": p, "wszystkie prawdziwe daty": both, "prawdziwe daty + cena z Binance": bn.reset_index()}
    res = Parallel(n_jobs=a.jobs)(delayed(run)(k, v) for k, v in V.items())
    T = pd.DataFrame([{"wariant": n, "okres": per, "test": "główny" if (n == "wszystkie prawdziwe daty" and per == "po ETF") else "", **v} for n, s, _ in res for per, v in s.items()])
    pd.set_option("display.width", 200)
    print(T.round(3).to_string(index=False))
    json.dump({"tests": T.to_dict("records"), "opoznione": LATE}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
