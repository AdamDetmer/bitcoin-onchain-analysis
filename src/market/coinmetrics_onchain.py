"""Zachowanie dużych graczy on-chain z darmowego API CoinMetrics (od 2010-2011).

- przepływy BTC na giełdy i z giełd: napływ = monety gotowe do sprzedaży,
  odpływ = wycofywanie na własne portfele (akumulacja),
- BTC trzymane na giełdach i ich udział w całej podaży,
- MVRV: wartość rynkowa / wartość zrealizowana (cena, po której monety ostatnio
  się ruszały); wysokie MVRV = posiadacze mają duże niezrealizowane zyski,
- liczba aktywnych adresów i adresów z niezerowym saldem, liczba transakcji, opłaty.

To miary "wielorybów i posiadaczy" do indeksu rozbieżności (H4): zestawiamy je
z sentymentem tłumu. Chłopaki z drugiej grupy biorą wieloryby z Dune (klucz API,
dane od 08.2021) i z płatnych metryk CoinMetrics - tu używamy tylko darmowych.

Uruchomienie z katalogu głównego repo (ok. minuty):
    python -m src.market.coinmetrics_onchain
"""
import os
import time

import numpy as np
import pandas as pd
import requests

API = "https://community-api.coinmetrics.io/v4/timeseries/asset-metrics"
OUT_PATH = os.path.join("data", "raw", "market", "coinmetrics_onchain.parquet")
METRICS = {
    "FlowInExNtv": "ex_inflow_btc",
    "FlowOutExNtv": "ex_outflow_btc",
    "SplyExNtv": "ex_supply_btc",
    "SplyCur": "supply_btc",
    "CapMVRVCur": "mvrv",
    "AdrActCnt": "active_addresses",
    "AdrBalCnt": "addresses_with_balance",
    "TxCnt": "tx_count",
    "FeeTotNtv": "fees_btc",
}


def fetch_coinmetrics(start: str = "2010-01-01") -> pd.DataFrame:
    params = {"assets": "btc", "metrics": ",".join(METRICS), "frequency": "1d",
              "start_time": start, "page_size": 10000, "paging_from": "start"}
    rows, url = [], API
    while url:
        for attempt in range(1, 6):
            resp = requests.get(url, params=params, timeout=120)
            if resp.status_code == 429:
                time.sleep(10 * attempt)
                continue
            resp.raise_for_status()
            break
        payload = resp.json()
        rows.extend(payload["data"])
        url, params = payload.get("next_page_url"), None   # następna strona ma parametry w adresie
        time.sleep(1)

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["time"]).dt.tz_localize(None).dt.normalize()
    df = df[["date"] + list(METRICS)].rename(columns=METRICS)
    for col in METRICS.values():
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["ex_netflow_btc"] = df["ex_inflow_btc"] - df["ex_outflow_btc"]
    df["ex_supply_share"] = df["ex_supply_btc"] / df["supply_btc"]
    df["mvrv_log"] = np.log(df["mvrv"])
    return df.sort_values("date").reset_index(drop=True)


def main() -> None:
    df = fetch_coinmetrics()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} dni ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}) -> {OUT_PATH}")
    first = {c: df.loc[df[c].notna(), "date"].min() for c in METRICS.values()}
    print("Pierwszy dzień z danymi:", {k: f"{v:%Y-%m-%d}" for k, v in first.items()})


if __name__ == "__main__":
    main()
