"""Czy H8 nie działa przed ETF-ami przez lukę w pozycjach największych traderów (top_pos_ls)? Opis, nie test hipotezy.

W plikach "metrics" Binance pola sum_toptrader_long_short_ratio i count_toptrader_long_short_ratio były puste prawie przez cały 2022 r. (sprawdzone
dla wszystkich 348 dni, src/risk/binance_versions.py), więc luka jest po stronie Binance, a nie w naszym pobieraniu. 21 z 315 dni giełda uzupełniła 22.12.2026, po nim. Indeks wielorybów powstaje wtedy bez tej miary.

Liczymy z zapisanych prognoz (var_es.parquet) zmianę łącznej straty FZ0 H8 względem HAR + rynek osobno dla dni z miarą i bez niej oraz dla każdego roku.
Przedziały 90%: bootstrap blokowy (kołowy, 10 dni, 5000 losowań). Podział na dni z miarą i bez niej wymyślono po znalezieniu luki (30.12.2026), a pierwsze
przeliczenie było w konsoli, przed zapisaniem tego skryptu; reguł nie dobierano do wyniku. Nie dowodzi to, co byłoby z pełnymi danymi z 2022 r.

    python -m src.risk.positioning_gap      (CPU, kilka sekund)
Wynik: data/processed/risk/positioning_gap.json
"""
import json
import os

import numpy as np
import pandas as pd

from src.divergence.index import _transform, rolling_z
from src.regimes.evaluation import fz0_loss

OUT = os.path.join("data", "processed", "risk", "positioning_gap.json")
H8, REF, LEVELS = "HAR + rynek + warstwy, ogon zależny od niezgody", "HAR + rynek", (0.01, 0.025, 0.05)


def main() -> None:
    P = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    z = rolling_z(_transform(P["top_pos_ls"], "log", P["date"]))
    z.index = P["date"]
    v = pd.read_parquet("data/processed/risk/var_es.parquet")
    loss = {m: pd.DataFrame({q: fz0_loss(d["r"], d[f"VaR{q}"], d[f"ES{q}"], q) for q in LEVELS}) for m in (H8, REF) for d in [v[v["model"] == m].set_index("date")]}
    k = loss[H8].dropna().index.intersection(loss[REF].dropna().index)
    a, b = loss[H8].loc[k], loss[REF].loc[k]
    has, pre = z.shift(1).reindex(k).notna().to_numpy(), k < pd.Timestamp("2024-01-11")          # prognoza na dzień t używa miary z dnia t-1
    rng, rows = np.random.default_rng(20261230), []
    for name, m in {"przed ETF-ami, razem": pre, "przed ETF-ami, miara dostępna": pre & has, "przed ETF-ami, brak miary": pre & ~has, "2021": k.year == 2021, "2022": k.year == 2022,
                    "2023": k.year == 2023, "po ETF-ach": ~pre}.items():
        A, B = a[m], b[m]
        x = 100 * ((A - B) / B.mean()).mean(axis=1).to_numpy()
        n = len(x)
        i = ((rng.integers(0, n, (5000, -(-n // 10)))[:, :, None] + np.arange(10)).reshape(5000, -1)[:, :n]) % n
        lo, hi = np.quantile(x[i].mean(axis=1), [0.05, 0.95])
        rows.append({"dni": name, "n": n, "dni_z_miara": int(has[m].sum()), "zmiana_straty_pct": float(x.mean()), "ci90": [float(lo), float(hi)]})
    raw = P.set_index("date")["top_pos_ls"].loc["2021-12-31":"2022-12-13"]
    print(pd.DataFrame(rows).to_string(index=False), "\nbrak miary 31.12.2021-13.12.2022:", int(raw.isna().sum()), "z", len(raw), "dni")
    json.dump({"wyniki": rows, "luka_dni": int(raw.isna().sum()), "luka_okres": ["2021-12-31", "2022-12-13"]}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
