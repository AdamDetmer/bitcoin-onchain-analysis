"""Warstwa wielorybów z pełnego blockchainu BTC (Google BigQuery): duże transakcje, wiek monet, SOPR.

Darmowy CoinMetrics nie daje wskaźników opartych na wieku monet (SOPR, CDD, wydatki posiadaczy
długoterminowych) - liczymy je sami z publicznego zbioru bigquery-public-data.crypto_bitcoin.

Dziennie (dzień UTC bloku, bez transakcji coinbase):
- duże transakcje: liczba i wolumen transakcji o łącznej wartości wyjść >= 100 / 1000 / 10 000 BTC
  (odpowiednik alertów Whale Alert; uwaga: wartość wyjść zawiera resztę wracającą do nadawcy,
  więc to "transakcje wielorybów", a nie dokładnie przelana kwota),
- wiek wydawanych monet (każde wejście łączymy z transakcją, w której moneta powstała):
  cdd - Coin Days Destroyed (BTC x dni od powstania; ruch starych monet = budzą się długoterminowi
  posiadacze), dormancy = cdd / wydane BTC, wydatki monet starszych niż 155 dni (LTH) i niż 1 rok,
- SOPR (Spent Output Profit Ratio, przybliżony): wartość wydanych monet po cenie z dnia wydania /
  wartość po cenie z dnia powstania. > 1 = sprzedaż z zyskiem, < 1 = ze stratą (kapitulacja).
  Wersje: asopr (bez monet żyjących < 1 h, standard z literatury), sopr_lth (wiek >= 155 dni),
  sopr_sth (< 155 dni). Ceny dzienne (zamknięcie), nie z chwili transakcji - stąd "przybliżony".
  Monety z czasów, gdy BTC nie miał ceny (przed 18.07.2010), są pomijane w SOPR.

Koszt: pełna historia ok. 420 GB z darmowego limitu 1 TB miesięcznie, dlatego nie ma tego w
update_data. Kolejne uruchomienia dopisują dni od początku miesiąca ostatniej obserwacji (ok. 115 GB -
połączenie z tabelą wszystkich transakcji jest konieczne, bo wydawana moneta mogła powstać dowolnie dawno).
Dopisywanie idzie w dwóch krokach: świeże wydatki do tabeli roboczej, potem daty powstania monet. W jednym
zapytaniu BigQuery nalicza sumę kolumn ze wszystkich użyć tabeli transactions, czyli także listę wejść z całej
historii (468 GB zamiast 115 GB; sprawdzone 23.12.2026).

Wymaga: python -m src.market.bigquery --login (jednorazowo) oraz python -m src.market.price
Uruchomienie z katalogu głównego repo:
    python -m src.market.bigquery_onchain            # pełna historia przy pierwszym razie, potem dopisuje
    python -m src.market.bigquery_onchain --dry      # tylko pokaż, ile GB przetworzy
"""
import argparse
import os

import pandas as pd
import requests
from google.cloud import bigquery

from src.market.bigquery import DATASET, client, query

PRICE_DAILY = os.path.join("data", "raw", "market", "btc_price_daily.parquet")
OUT_PATH = os.path.join("data", "raw", "market", "bigquery_onchain_daily.parquet")
WORK_DATASET = "work"                 # zbiór roboczy w projekcie użytkownika (sandbox: tabele żyją 60 dni)
MAX_GB_FULL = 500
MAX_GB_UPDATE = 130
LTH_DAYS = 155

SQL = """
WITH
tx_created AS (
  SELECT `hash` AS h, block_timestamp AS created
  FROM `{ds}.transactions`
),
spent AS (
  SELECT DATE(t.block_timestamp) AS day, t.block_timestamp AS spent_ts,
         i.value / 1e8 AS btc, i.spent_transaction_hash AS h
  FROM `{ds}.transactions` AS t, UNNEST(t.inputs) AS i
  WHERE NOT t.is_coinbase {since_filter}
),
aged AS (
  SELECT s.day, s.btc,
         TIMESTAMP_DIFF(s.spent_ts, c.created, SECOND) / 86400 AS age_days,
         ps.price AS p_spent, pc.price AS p_created
  FROM spent AS s
  JOIN tx_created AS c USING (h)
  LEFT JOIN `{price}` AS ps ON ps.day = s.day
  LEFT JOIN `{price}` AS pc ON pc.day = DATE(c.created)
),
coin_age AS (
  SELECT day,
    SUM(btc) AS spent_btc,
    SUM(btc * age_days) AS cdd,
    SUM(IF(age_days >= {lth}, btc, 0)) AS spent_lth_btc,
    SUM(IF(age_days >= 365, btc, 0)) AS spent_1y_btc,
    SAFE_DIVIDE(SUM(IF(p_created > 0, btc * p_spent, 0)), SUM(IF(p_created > 0, btc * p_created, 0))) AS sopr,
    SAFE_DIVIDE(SUM(IF(p_created > 0 AND age_days >= 1/24, btc * p_spent, 0)),
                SUM(IF(p_created > 0 AND age_days >= 1/24, btc * p_created, 0))) AS asopr,
    SAFE_DIVIDE(SUM(IF(p_created > 0 AND age_days >= {lth}, btc * p_spent, 0)),
                SUM(IF(p_created > 0 AND age_days >= {lth}, btc * p_created, 0))) AS sopr_lth,
    SAFE_DIVIDE(SUM(IF(p_created > 0 AND age_days >= 1/24 AND age_days < {lth}, btc * p_spent, 0)),
                SUM(IF(p_created > 0 AND age_days >= 1/24 AND age_days < {lth}, btc * p_created, 0))) AS sopr_sth,
    SUM(IF(p_created > 0, btc * (p_spent - p_created), 0)) AS realized_pnl_usd
  FROM aged
  GROUP BY day
),
whales AS (
  SELECT DATE(block_timestamp) AS day,
    COUNT(*) AS n_tx_bq,
    SUM(output_value) / 1e8 AS tx_volume_btc,
    SUM(fee) / 1e8 AS fees_btc,
    COUNTIF(output_value >= 100 * 1e8) AS whale_tx_100,
    COUNTIF(output_value >= 1000 * 1e8) AS whale_tx_1k,
    COUNTIF(output_value >= 10000 * 1e8) AS whale_tx_10k,
    SUM(IF(output_value >= 1000 * 1e8, output_value, 0)) / 1e8 AS whale_volume_1k_btc
  FROM `{ds}.transactions`
  WHERE NOT is_coinbase {since_filter_whales}
  GROUP BY day
)
SELECT * FROM whales FULL OUTER JOIN coin_age USING (day)
ORDER BY day
"""


def _early_prices() -> pd.DataFrame:
    """Ceny sprzed 09.2014 (Yahoo zaczyna się później) z wykresu market-price blockchain.com."""
    url = "https://api.blockchain.info/charts/market-price?timespan=all&format=json&sampled=false"
    vals = requests.get(url, timeout=60).json()["values"]
    df = pd.DataFrame(vals).rename(columns={"x": "day", "y": "price"})
    df["day"] = pd.to_datetime(df["day"], unit="s").dt.normalize()
    return df


def upload_prices(bq: bigquery.Client) -> str:
    """Tabela dziennych cen w zbiorze roboczym (ładowanie danych w BigQuery jest darmowe)."""
    yahoo = pd.read_parquet(PRICE_DAILY)[["date", "price"]].rename(columns={"date": "day"})
    yahoo["day"] = pd.to_datetime(yahoo["day"])
    early = _early_prices()
    early = early[early["day"] < yahoo["day"].min()]
    prices = pd.concat([early, yahoo]).drop_duplicates("day", keep="last").sort_values("day")
    days = pd.date_range("2009-01-03", prices["day"].max(), freq="D")
    prices = prices.set_index("day").reindex(days).ffill().fillna(0.0).rename_axis("day").reset_index()
    prices["day"] = prices["day"].dt.date

    ds = bigquery.Dataset(f"{bq.project}.{WORK_DATASET}")
    ds.location = "US"                       # ten sam region co publiczny zbiór
    bq.create_dataset(ds, exists_ok=True)
    table = f"{bq.project}.{WORK_DATASET}.btc_price_daily"
    job = bq.load_table_from_dataframe(prices, table, job_config=bigquery.LoadJobConfig(
        write_disposition="WRITE_TRUNCATE",
        schema=[bigquery.SchemaField("day", "DATE"), bigquery.SchemaField("price", "FLOAT64")]))
    job.result()
    print(f"Ceny: {len(prices)} dni w {table}")
    return table


def build_sql(price_table: str, since: str | None) -> str:
    f = f"AND t.block_timestamp_month >= '{since}'" if since else ""
    fw = f"AND block_timestamp_month >= '{since}'" if since else ""
    return SQL.format(ds=DATASET, price=price_table, lth=LTH_DAYS, since_filter=f, since_filter_whales=fw)


def split_sql(price_table: str, since: str, spent_table: str) -> tuple[str, str]:
    """To samo co build_sql, ale CTE `spent` jest osobnym zapytaniem (zapis do tabeli roboczej)."""
    sql = build_sql(price_table, since)
    i, j = sql.index("spent AS ("), sql.index("aged AS (")
    w = sql.index("whales AS (")
    spent = sql[i + len("spent AS ("):j].strip().rstrip(",").rstrip(")")
    age = f"{sql[:i]}{sql[j:w].rstrip().rstrip(',')}\nSELECT * FROM coin_age ORDER BY day".replace("FROM spent AS s", f"FROM `{spent_table}` AS s")
    return spent, age


def whales_sql(since: str) -> str:
    sql = build_sql("-", since)
    w, e = sql.index("whales AS (") + len("whales AS ("), sql.index("SELECT * FROM whales FULL")
    return sql[w:e].strip().rstrip(")")


def dry_gb(bq: bigquery.Client, sql: str) -> float:
    return bq.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)).total_bytes_processed / 1e9


def update(bq: bigquery.Client, price_table: str, since: str, dry: bool) -> pd.DataFrame | None:
    spent_table = f"{bq.project}.{WORK_DATASET}.spent_recent"
    spent, age = split_sql(price_table, since, spent_table)
    created = f"SELECT `hash`, block_timestamp FROM `{DATASET}.transactions`"
    gb = {"świeże wydatki": dry_gb(bq, spent), "duże transakcje": dry_gb(bq, whales_sql(since)), "daty powstania monet": dry_gb(bq, created)}
    print(f"Od {since}: " + ", ".join(f"{k} {v:.1f} GB" for k, v in gb.items()) + f"; razem ok. {sum(gb.values()):.0f} GB + tabela robocza")
    if dry:
        return None
    if sum(gb.values()) > MAX_GB_UPDATE:
        raise RuntimeError(f"Ponad limit {MAX_GB_UPDATE} GB - przerwane")
    bq.delete_table(spent_table, not_found_ok=True)
    query(bq, spent, max_gb=MAX_GB_UPDATE, destination=spent_table)
    try:
        coin = query(bq, age, max_gb=MAX_GB_UPDATE).to_dataframe()
    finally:
        bq.delete_table(spent_table, not_found_ok=True)
    return query(bq, whales_sql(since), max_gb=MAX_GB_UPDATE).to_dataframe().merge(coin, on="day", how="outer")


def derived(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["date"] = pd.to_datetime(df.pop("day"))
    num = [c for c in df.columns if c != "date"]
    df[num] = df[num].apply(pd.to_numeric, errors="coerce").astype("float64")   # NUMERIC -> Decimal -> float
    df["dormancy_days"] = df["cdd"] / df["spent_btc"]
    df["lth_spent_share"] = df["spent_lth_btc"] / df["spent_btc"]
    df["whale_volume_share"] = df["whale_volume_1k_btc"] / df["tx_volume_btc"]
    cols = ["date"] + [c for c in df.columns if c != "date"]
    return df[cols].sort_values("date").reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="BigQuery: wieloryby, wiek monet, SOPR")
    parser.add_argument("--dry", action="store_true", help="tylko oszacuj koszt zapytania")
    parser.add_argument("--full", action="store_true", help="przelicz całą historię (ok. 420 GB)")
    args = parser.parse_args()

    old = None if args.full or not os.path.exists(OUT_PATH) else pd.read_parquet(OUT_PATH)
    since = None if old is None else f"{old['date'].max():%Y-%m-01}"
    bq = client()
    price_table = upload_prices(bq)
    if since and args.dry:
        update(bq, price_table, since, dry=True)
        return
    sql = build_sql(price_table, since)
    if args.dry:
        job = bq.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
        print(f"Zapytanie ({'od ' + since if since else 'pełna historia'}) przetworzy "
              f"{job.total_bytes_processed / 1e9:.1f} GB")
        return

    print(f"Liczę {'od ' + since if since else 'pełną historię'} (kilka-kilkanaście minut)...")
    new = derived(update(bq, price_table, since, dry=False) if since else query(bq, sql, max_gb=MAX_GB_FULL).to_dataframe())
    if old is not None:
        new = pd.concat([old[old["date"] < pd.Timestamp(since)], new]).drop_duplicates("date", keep="last")
    new = new[new["date"] < pd.Timestamp.today().normalize()]       # bieżący dzień jest niepełny
    new.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(new)} dni ({new['date'].min():%Y-%m-%d} - {new['date'].max():%Y-%m-%d}) -> {OUT_PATH}")
    yearly = new.groupby(new["date"].dt.year).agg(
        whale_tx_1k=("whale_tx_1k", "median"), sopr=("asopr", "median"),
        dormancy=("dormancy_days", "median"), lth_share=("lth_spent_share", "median"))
    print(yearly.round(3).to_string())


if __name__ == "__main__":
    main()
