"""H8 - czy sygnał wieku monet to nie artefakt przenoszenia monet między własnymi portfelami giełd (pomysł IV-1, wersja bez BigQuery).

CDD skacze, gdy giełda albo powiernik przekłada stare monety u siebie, choć nikt nic nie sprzedaje. Potwierdzone przypadki z naszego okresu:
  28.05.2024      Mt. Gox, ok. 141,7 tys. BTC do nowego portfela własnego (The Block, Cointelegraph za Arkham),
  22-23.11.2025   Coinbase, ok. 800 tys. BTC, zapowiedziana migracja portfeli (Coinbase, CryptoSlate),
  06.12.2026      Binance, 340,5 tys. BTC, 94% CDD z tego dnia (szacunek CryptoQuant).
Warianty miary cdd w indeksie wielorybów:
  bez znanych     - te cztery dni usunięte (średnia 7 dni liczy się z pozostałych),
  bez skoków      - każdy dzień powyżej 5 x mediana z poprzednich 30 dni usunięty (reguła bez wiedzy o zdarzeniach i bez przyszłości),
  tylko skoki     - log(CDD / mediana 30 dni) przycięty od dołu do zera poniżej progu 5 (sama informacja o skokach).

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - statystyka jak w src.risk.anatomy: łączna strata FZ0 vs HAR + rynek po 11.01.2024;
  - "wkład CDD" = wynik bez CDD minus wynik pełnego modelu. Sygnał nie jest artefaktem przetasowań, gdy "bez znanych" ORAZ "bez skoków"
    zachowują co najmniej połowę wkładu;
  - dodatkowo ocena pełnego modelu z pominięciem 7 dni po każdym znanym przetasowaniu;
  - model z prerejestracji bez zmian.
Pełna wersja (rozpoznawanie własnych transferów w blockchainie) wymaga BigQuery i nie jest tu zrobiona.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.risk.cdd_clean [--jobs 5]
Wynik: data/processed/risk/cdd_clean.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd

import src.risk.var_es as V
from src.divergence.index import build_index
from src.risk.anatomy import PERIODS, joint
from src.risk.long_eval import REF
from src.risk.placebo import TAIL
from src.risk.premium_parts import compare, swap

KNOWN = pd.to_datetime(["2024-05-28", "2025-11-22", "2025-11-23", "2026-12-06"])
K = 5


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    from src.risk.robust_layers import core_without
    from scipy.stats import norm
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=5)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    c = panel.set_index("date")["cdd"]
    x = c / c.shift(1).rolling(30, min_periods=20).median()
    CORE = list(V.CORE)
    variants = {"pełny model": (build_index(panel).set_index("date")[CORE], CORE), "bez CDD": (core_without(panel, "wieloryby", "cdd")[CORE], CORE),
                "bez znanych": (swap(panel, "cdd", c.mask(c.index.isin(KNOWN))), CORE), "bez skoków": (swap(panel, "cdd", c.mask(x > K)), CORE),
                "tylko skoki": (swap(panel, "cdd", x.where(x > K, 1.0).where(x.notna())), CORE)}
    print(f"skoki > {K}x: {(x > K).sum()} dni, po ETF {(x.loc['2024-01-11':] > K).sum()}")
    T, vs, D, ref = compare(variants, a.jobs)
    e = T[T["okres"] == "po ETF"].set_index("wariant")["zmiana_pct"]
    share = {v: float((e["bez CDD"] - e[v]) / (e["bez CDD"] - e["pełny model"])) for v in ("bez znanych", "bez skoków", "tylko skoki")}
    J = joint(D["pełny model"], ref, PERIODS["po ETF"])
    near = np.zeros(len(J), bool)
    for d in KNOWN:
        near |= (J.index > d) & (J.index <= d + pd.Timedelta(days=7))
    t = diebold_mariano(J.loc[~near, TAIL], J.loc[~near, REF])
    out = {"zmiana_pct": 100 * float(J.loc[~near, TAIL].mean() / J.loc[~near, REF].mean() - 1), "p_jednostronne": float(norm.cdf(t["DM"])), "n": int((~near).sum()), "pominiete": int(near.sum())}
    pd.set_option("display.width", 200)
    print(T[T["okres"] != "przed ETF"].round(3).to_string(index=False)); print(pd.DataFrame(vs).round(3).to_string(index=False))
    print("zachowana część wkładu CDD:", {k: round(v, 2) for k, v in share.items()}); print("pełny model bez tygodni po przetasowaniach:", out)
    json.dump({"tests": T.to_dict("records"), "vs_pelny": vs, "zachowana_czesc": share, "bez_tygodni": out},
              open(os.path.join("data", "processed", "risk", "cdd_clean.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
