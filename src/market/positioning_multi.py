"""Pozycje traderów z OKX i Bybit (druga lista pomysłów, pkt 10): publiczne API bez klucza, dane dzienne.

  okx_top_pos  - OKX, najwięksi traderzy (5% kont z największym depozytem): pozycje długie / krótkie, od 02.2024 (kontrakty USDT i USD);
  okx_top_acc  - OKX, ci sami traderzy, liczba kont długich / krótkich, od 02.2024;
  okx_all_acc  - OKX, wszystkie konta, od 01.2024;
  bybit_acc    - Bybit, wszystkie konta długie / krótkie, od 07.2020 (kontrakty USDT i USD).
Wartość to średnia logarytmów z dwóch kontraktów. Data = doba UTC, w której zaczyna się przedział, więc wartość jest znana najpóźniej na koniec tej doby.

Uruchomienie z katalogu głównego repo (ok. 1 min):
    python -m src.market.positioning_multi
Wynik: data/raw/market/positioning_multi.parquet
"""
import os
import time

import numpy as np
import pandas as pd
import requests

OUT = os.path.join("data", "raw", "market", "positioning_multi.parquet")
OKX = "https://www.okx.com/api/v5/rubik/stat/contracts/"
BYBIT = "https://api.bybit.com/v5/market/account-ratio"
EP = {"okx_top_pos": "long-short-position-ratio-contract-top-trader", "okx_top_acc": "long-short-account-ratio-contract-top-trader", "okx_all_acc": "long-short-account-ratio-contract"}
ms = lambda t: int(pd.Timestamp(t).timestamp() * 1000)


def _get(url: str, params: dict) -> dict:
    for k in range(6):
        r = requests.get(url, params=params, timeout=30)
        if r.status_code == 200:
            return r.json()
        time.sleep(2 * (k + 1))                                   # limit zapytań: czekamy, nie obchodzimy
    r.raise_for_status()


def okx(ep: str, inst: str) -> pd.Series:
    rows, now = {}, pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    for a in pd.date_range("2024-01-01", now, freq="90D"):
        j = _get(OKX + ep, {"instId": inst, "period": "1Dutc", "limit": 100, "begin": ms(a) - 1, "end": ms(a + pd.Timedelta(days=90))})
        if j.get("code") != "0":
            raise RuntimeError(j.get("msg"))
        rows |= {pd.Timestamp(int(t), unit="ms"): float(v) for t, v in j["data"]}
        time.sleep(0.45)
    return pd.Series(rows, dtype=float).sort_index()


def bybit(sym: str) -> pd.Series:
    rows, now = {}, pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    for a in pd.date_range("2020-07-01", now, freq="400D"):
        j = _get(BYBIT, {"category": "linear" if sym.endswith("T") else "inverse", "symbol": sym, "period": "1d", "limit": 500, "startTime": ms(a), "endTime": ms(a + pd.Timedelta(days=400))})
        rows |= {pd.Timestamp(int(x["timestamp"]), unit="ms"): float(x["buyRatio"]) / float(x["sellRatio"]) for x in j["result"]["list"] if float(x["sellRatio"]) > 0}
        time.sleep(0.3)
    return pd.Series(rows, dtype=float).sort_index()


def main() -> None:
    S = {}
    for name, ep in EP.items():
        S[name] = pd.concat([np.log(okx(ep, i)) for i in ("BTC-USDT-SWAP", "BTC-USD-SWAP")], axis=1).mean(axis=1)
    S["bybit_acc"] = pd.concat([np.log(bybit(s)) for s in ("BTCUSDT", "BTCUSD")], axis=1).mean(axis=1)
    D = pd.DataFrame({k: s[~s.index.normalize().duplicated(keep="last")].rename(lambda t: t.normalize()) for k, s in S.items()})
    D = D[D.index < pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()].sort_index()
    D.rename_axis("date").to_parquet(OUT)
    print(D.agg(["count", "min", "max", "std"]).round(3).to_string()); print({c: (str(D[c].first_valid_index().date()), int(D[c].loc[D[c].first_valid_index():].isna().sum())) for c in D})


if __name__ == "__main__":
    main()
