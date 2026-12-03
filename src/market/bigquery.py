"""Połączenie z Google BigQuery (publiczny zbiór całego blockchainu BTC) w trybie sandbox.

Sandbox jest darmowy i bez karty: 1 TB przetworzonych danych miesięcznie, tabele wynikowe
znikają po 60 dniach. Każde zapytanie najpierw sprawdzamy na sucho (dry run) i przerywamy,
jeśli przekroczy limit MAX_GB - żeby jednym błędem nie zużyć miesięcznego limitu.

Jednorazowa konfiguracja:
1. W .env wpis GCP_PROJECT=<identyfikator projektu z console.cloud.google.com>.
2. Logowanie (otwiera przeglądarkę, trzeba kliknąć "Zezwól"; token zapisuje się poza repo,
   w katalogu użytkownika, w ~/.config/pydata):
       python -m src.market.bigquery --login

Sprawdzenie połączenia i stanu zbioru:
    python -m src.market.bigquery
"""
import argparse
import os

import pydata_google_auth
from google.cloud import bigquery

ENV_PATH = ".env"
SCOPES = ["https://www.googleapis.com/auth/bigquery"]
DATASET = "bigquery-public-data.crypto_bitcoin"
MAX_GB = 400            # bezpiecznik na jedno zapytanie (limit sandboxa: 1000 GB miesięcznie)


def _project() -> str:
    if os.path.exists(ENV_PATH):
        with open(ENV_PATH, encoding="utf-8") as f:
            for line in f:
                key, _, value = line.partition("=")
                if key.strip() == "GCP_PROJECT" and value.strip():
                    return value.strip().strip('"').strip("'")
    raise KeyError("W .env brakuje GCP_PROJECT=<identyfikator projektu Google Cloud>")


def client(login: bool = False) -> bigquery.Client:
    if login:
        creds = pydata_google_auth.get_user_credentials(
            SCOPES, credentials_cache=pydata_google_auth.cache.READ_WRITE, use_local_webserver=True)
    else:
        # bez --login tylko zapisany token - skrypty w tle nie mogą czekać na przeglądarkę
        creds = pydata_google_auth.cache.READ_WRITE.load()
        if creds is None:
            raise PermissionError("Brak zapisanego logowania - uruchom: python -m src.market.bigquery --login")
    return bigquery.Client(project=_project(), credentials=creds)


def query(bq: bigquery.Client, sql: str, max_gb: float = MAX_GB, **job_kwargs):
    """Zapytanie z bezpiecznikiem: najpierw dry run, potem właściwe uruchomienie."""
    dry = bq.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False, **job_kwargs))
    gb = dry.total_bytes_processed / 1e9
    if gb > max_gb:
        raise RuntimeError(f"Zapytanie przetworzyłoby {gb:.0f} GB (limit {max_gb} GB) - przerwane")
    print(f"  BigQuery: {gb:.1f} GB")
    return bq.query(sql, job_config=bigquery.QueryJobConfig(**job_kwargs)).result()


def check(bq: bigquery.Client) -> None:
    for name in ("transactions", "inputs", "outputs"):
        t = bq.get_table(f"{DATASET}.{name}")
        print(f"{name}: {t.num_rows / 1e9:.2f} mld wierszy, {t.num_bytes / 1e12:.2f} TB, zmieniona {t.modified:%Y-%m-%d}")
    sql = (f"SELECT MAX(timestamp) AS last_block FROM `{DATASET}.blocks` "
           "WHERE timestamp_month >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 MONTH)")
    last = list(query(bq, sql, max_gb=1))[0]["last_block"]
    print(f"Ostatni blok w zbiorze: {last}")


def main() -> None:
    parser = argparse.ArgumentParser(description="BigQuery: logowanie i test połączenia")
    parser.add_argument("--login", action="store_true", help="zaloguj się kontem Google (otwiera przeglądarkę)")
    args = parser.parse_args()
    bq = client(login=args.login)
    print(f"Połączono z projektem {bq.project}")
    check(bq)


if __name__ == "__main__":
    main()
