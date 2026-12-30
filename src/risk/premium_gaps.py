"""Czy dziury w premii Coinbase wpływają na H8 (wynik kontroli danych, src.summary.input_check).

Godzinowe ceny Binance pochodzą z CryptoDataDownload, które od 2025 r. gubi godziny, więc premii brakuje w ok. 47 dniach 2025-2026. Świece 5-minutowe
z archiwum Binance są pełne. Liczymy premię od nowa z zamknięć godzin z tych świec i powtarzamy H8.

USTALONE PRZED URUCHOMIENIEM (30.12.2026): H8 vs HAR + rynek, łączna strata FZ0 po 11.01.2024, DM jednostronny; dziury "nie mają znaczenia",
gdy p < 0,05 i zostaje co najmniej połowa z -2,02%. To test odporności, nie nowa hipoteza. Główny panel zostaje bez zmian do ostatecznego
zamrożenia danych (IV 2027); wtedy premia zostanie policzona ze świec 5-minutowych.

    python -m src.risk.premium_gaps      (CPU, ok. 1 min)
Wynik: data/processed/risk/premium_gaps.json
"""
import json
import os

import pandas as pd

from src.risk.measure_checks import run

OUT = os.path.join("data", "processed", "risk", "premium_gaps.json")
MKT = os.path.join("data", "raw", "market")


def full_premium() -> pd.Series:
    k = pd.read_parquet(os.path.join(MKT, "btc_5m.parquet"), columns=["ts", "close"]).set_index("ts")["close"]
    k = k[k.index.minute == 55]                                       # świeca 55-60 min zamyka godzinę
    k.index = k.index.floor("h")
    c = pd.read_parquet(os.path.join(MKT, "coinbase_hourly.parquet")).set_index("ts")["close"]
    x = pd.concat([c.rename("c"), k.rename("b")], axis=1, join="inner")
    g = (100 * (x["c"] / x["b"] - 1)).groupby(x.index.floor("D"))
    return g.mean()[g.size() >= 20]


def main() -> None:
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    q, f = p.set_index("date"), full_premium()
    old = q["coinbase_premium_pct"]
    q["coinbase_premium_pct"] = f.reindex(q.index)
    added = q["coinbase_premium_pct"].notna() & old.isna()
    info = {"dodane_dni": int(added.sum()), "dodane_od_2025": int(added.loc["2025":].sum()), "utracone_dni": int((q["coinbase_premium_pct"].isna() & old.notna()).sum()),
            "korelacja_wspolnych": float(old.corr(q["coinbase_premium_pct"])), "max_roznica_wspolnych": float((old - q["coinbase_premium_pct"]).abs().max())}
    print(info)
    _, S, _ = run("premia bez dziur", q.reset_index())
    T = pd.DataFrame([{"wariant": "premia bez dziur", "okres": k, "test": "główny" if k == "po ETF" else "", **v} for k, v in S.items()])
    print(T.round(4).to_string(index=False))
    json.dump({"tests": T.to_dict("records"), "info": info}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
