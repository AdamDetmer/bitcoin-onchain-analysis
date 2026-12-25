"""Wydane monety w przekroju: dzień x pasmo wieku x typ transakcji x wielkość (pomysły IV-1 w pełnej wersji i IV-2).

Jeden skan całej historii (darmowy limit BigQuery: 1 TB miesięcznie), dlatego od razu zapisujemy kostkę, z której wszystkie warianty CDD
liczymy lokalnie. Każde wejście transakcji łączymy z dniem powstania monety. Wymiary:
  pasmo (dni):  0-1, 1-7, 7-30, 30-155, 155-365, 1-2 lata, 2-5 lat, 5+ lat;
  typ:          konsolidacja (co najmniej 2 wejścia, 1 wyjście: brak reszty i brak drugiego odbiorcy), przeniesienie (1 wejście, 1 wyjście),
                zwykła (2 wyjścia: płatność i reszta), wypłata zbiorcza (3 i więcej wyjść);
  wielkość:     suma wyjść transakcji < 100, 100-1000, >= 1000 BTC.
Miary: btc, cdd (BTC x dni), koszt (BTC x cena z dnia powstania, USD), n (liczba wejść).
Typ to reguła z budowy transakcji, a nie rozpoznany właściciel: konsolidacja bywa też wpłatą na giełdę, a przeniesienie sprzedażą OTC.

Uruchomienie z katalogu głównego repo:
    python -m src.market.bigquery_age --dry
    python -m src.market.bigquery_age            # raz; nie nadpisuje istniejącego pliku
Wynik: data/raw/market/bigquery_age_cube.parquet
"""
import argparse
import os

import pandas as pd

from src.market.bigquery import DATASET, client, query
from src.market.bigquery_onchain import WORK_DATASET, dry_gb

OUT = os.path.join("data", "raw", "market", "bigquery_age_cube.parquet")
MAX_GB = 530
BANDS = ["0-1d", "1-7d", "7-30d", "30-155d", "155-365d", "1-2l", "2-5l", "5l+"]
SQL = """
WITH created AS (SELECT `hash` AS h, block_timestamp AS created FROM `{ds}.transactions`),
spent AS (
  SELECT DATE(t.block_timestamp) AS day, t.block_timestamp AS ts, i.value / 1e8 AS btc, i.spent_transaction_hash AS h,
    CASE WHEN t.output_count = 1 AND t.input_count >= 2 THEN 'konsolidacja' WHEN t.output_count = 1 THEN 'przeniesienie'
         WHEN t.output_count = 2 THEN 'zwykła' ELSE 'zbiorcza' END AS typ,
    CASE WHEN t.output_value >= 1000 * 1e8 THEN 2 WHEN t.output_value >= 100 * 1e8 THEN 1 ELSE 0 END AS rozmiar
  FROM `{ds}.transactions` AS t, UNNEST(t.inputs) AS i
  WHERE NOT t.is_coinbase AND t.block_timestamp_month >= '2013-01-01'
),
aged AS (
  SELECT s.day, s.typ, s.rozmiar, s.btc, TIMESTAMP_DIFF(s.ts, c.created, SECOND) / 86400 AS age, p.price
  FROM spent AS s JOIN created AS c USING (h) LEFT JOIN `{price}` AS p ON p.day = DATE(c.created)
)
SELECT day, typ, rozmiar, RANGE_BUCKET(age, [1.0, 7.0, 30.0, 155.0, 365.0, 730.0, 1826.0]) AS pasmo,
  SUM(btc) AS btc, SUM(btc * age) AS cdd, SUM(btc * price) AS koszt_usd, COUNT(*) AS n
FROM aged GROUP BY day, typ, rozmiar, pasmo
"""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()
    bq = client()
    sql = SQL.format(ds=DATASET, price=f"{bq.project}.{WORK_DATASET}.btc_price_daily")
    if a.dry:
        print(f"Zapytanie przetworzy {dry_gb(bq, sql):.1f} GB")
        return
    if os.path.exists(OUT):
        raise SystemExit(f"{OUT} już istnieje - usuń ręcznie, jeśli naprawdę trzeba skanować od nowa")
    d = query(bq, sql, max_gb=MAX_GB).to_dataframe()
    d["date"] = pd.to_datetime(d.pop("day"))
    for c in ("btc", "cdd", "koszt_usd"):
        d[c] = pd.to_numeric(d[c], errors="coerce").astype("float64")
    d["pasmo"] = pd.Categorical([BANDS[int(i)] for i in d["pasmo"]], categories=BANDS, ordered=True)
    d = d.sort_values(["date", "typ", "rozmiar", "pasmo"]).reset_index(drop=True)
    d.to_parquet(OUT, index=False)
    print(f"Zapisano {len(d):,} wierszy, {d['date'].min():%Y-%m-%d} - {d['date'].max():%Y-%m-%d} -> {OUT}")


if __name__ == "__main__":
    main()
