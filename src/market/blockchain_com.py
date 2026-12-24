"""Dane sieci Bitcoin i górników z blockchain.com (darmowe API wykresów, bez klucza, od 2009).

Uzupełnia CoinMetrics o to, czego darmowa wersja CoinMetrics nie daje:
- górnicy: hashrate, trudność, przychody, opłaty; z nich wskaźniki z literatury:
  * hash ribbons - średnia 30 dni hashrate'u poniżej średniej 60 dni = kapitulacja górników,
  * Puell multiple - dzienny przychód górników / średnia z 365 dni (wysoki = górnicy
    zarabiają ponad normę i sprzedają; niski = stres górników),
- aktywność sieci: transakcje, unikalne adresy, wolumen on-chain, mempool (kolejka
  niepotwierdzonych transakcji = popyt na przestrzeń w bloku), liczba UTXO.

Uruchomienie z katalogu głównego repo (ok. 1 minuty):
    python -m src.market.blockchain_com
"""
import os
import time

import numpy as np
import pandas as pd
import requests

API = "https://api.blockchain.info/charts/{chart}"
OUT_PATH = os.path.join("data", "raw", "market", "blockchain_com_daily.parquet")
# wykres -> (kolumna, agregacja dzienna: "mean" dla przepływów, "last" dla stanów)
CHARTS = {
    "hash-rate": ("hashrate_ths", "mean"),
    "difficulty": ("difficulty", "last"),
    "miners-revenue": ("miners_revenue_usd", "mean"),
    "transaction-fees-usd": ("fees_usd", "mean"),
    "n-transactions": ("n_tx", "mean"),
    "n-unique-addresses": ("n_unique_addresses", "mean"),
    "estimated-transaction-volume-usd": ("onchain_volume_usd", "mean"),
    "output-volume": ("output_volume_btc", "mean"),
    "avg-block-size": ("avg_block_size_mb", "mean"),
    "mempool-size": ("mempool_bytes", "mean"),
    "mempool-count": ("mempool_tx", "mean"),
    "utxo-count": ("utxo_count", "last"),
}


def fetch_chart(chart: str) -> pd.Series:
    for attempt in range(1, 6):
        try:
            resp = requests.get(API.format(chart=chart), timeout=180,
                                params={"timespan": "all", "format": "json", "sampled": "false"})
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
            time.sleep(15 * attempt)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            time.sleep(15 * attempt)
            continue
        resp.raise_for_status()
        values = resp.json().get("values", [])
        time.sleep(1)
        return pd.Series({pd.to_datetime(v["x"], unit="s"): v["y"] for v in values}, dtype=float)
    raise RuntimeError(f"blockchain.com: nie udało się pobrać {chart}")


def fetch_blockchain_com() -> pd.DataFrame:
    cols = {}
    old = pd.read_parquet(OUT_PATH).set_index("date") if os.path.exists(OUT_PATH) else None
    for chart, (name, how) in CHARTS.items():
        try:
            s = fetch_chart(chart)
        except RuntimeError as exc:
            # jeden niedziałający wykres (np. utxo-count od 12.2026) nie blokuje odświeżenia pozostałych
            if old is None or name not in old:
                raise
            print(f"Uwaga: {exc} - zostają poprzednie wartości (do {old[name].last_valid_index():%Y-%m-%d})")
            cols[name] = old[name].dropna()
            continue
        s = s.groupby(s.index.normalize()).agg(how)
        cols[name] = s
        print(f"{chart}: {len(s)} dni ({s.index.min():%Y-%m-%d} - {s.index.max():%Y-%m-%d})")
    df = pd.DataFrame(cols).sort_index()
    df.index.name = "date"
    hr = df["hashrate_ths"]
    df["hash_ribbon"] = hr.rolling(30, min_periods=30).mean() / hr.rolling(60, min_periods=60).mean() - 1
    df["miner_capitulation"] = (df["hash_ribbon"] < 0).astype("Int8").where(df["hash_ribbon"].notna())
    rev = df["miners_revenue_usd"]
    df["puell_multiple"] = rev / rev.rolling(365, min_periods=365).mean()
    df["fee_share_pct"] = 100 * df["fees_usd"] / rev
    df["mempool_log"] = np.log1p(df["mempool_bytes"])
    return df.reset_index()


def main() -> None:
    df = fetch_blockchain_com()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")


if __name__ == "__main__":
    main()
