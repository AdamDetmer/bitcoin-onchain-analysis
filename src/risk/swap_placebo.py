"""Kontrola reguły "wariant niesie sygnał, gdy zachowuje co najmniej połowę wkładu" (src.risk.cdd_clean, cdd_bands, premium_parts).

Ile wkładu miary "zachowałby" szereg, który nic nie wie o danym dniu? CDD (albo premię Coinbase) przesuwamy w czasie o losową liczbę dni
(co najmniej 180, kołowo): rozkład i trwałość zostają, związek z datą znika. Potem ta sama procedura co dla prawdziwych wariantów.

DODANE PO OBEJRZENIU wyników cdd_bands (24.12.2026), bo prawie każdy kawałek CDD przekraczał próg 50%. Reguła zapisana przed uruchomieniem:
wariant uznajemy za niosący sygnał ponad przypadek tylko wtedy, gdy zachowana część przekracza 95. percentyl placebo.

DODANE 31.12.2026, po obejrzeniu wyników stablecoin_parts: placebo premii oraz --szereg usdc, czyli przesunięty w czasie kurs USDC
w miejscu premii. Kurs USDC prawie się nie zmienia, więc trzeba sprawdzić, czy nie pomaga sam jego kształt, bez związku z datą.

Uruchomienie z katalogu głównego repo (CPU, ok. 6 min na miarę przy 10 procesach):
    python -m src.risk.swap_placebo --col cdd [--n 40] [--jobs 8]
    python -m src.risk.swap_placebo --col coinbase_premium_pct [--szereg usdc]
Wynik: data/processed/risk/swap_placebo_<miara>[_<szereg>].json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd

import src.risk.var_es as V
from src.divergence.index import build_index
from src.risk.premium_parts import compare, swap

LAYER = {"cdd": "wieloryby", "coinbase_premium_pct": "instytucje"}


def main() -> None:
    from src.risk.robust_layers import core_without
    ap = argparse.ArgumentParser()
    ap.add_argument("--col", choices=list(LAYER), default="cdd")
    ap.add_argument("--szereg", choices=["usdc", "dai", "usdt"], help="przesuwany kurs stablecoina zamiast samej miary (tylko dla premii)")
    ap.add_argument("--n", type=int, default=40)
    ap.add_argument("--jobs", type=int, default=8)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    s, CORE = panel.set_index("date")[a.col], list(V.CORE)
    if a.szereg:
        if a.col != "coinbase_premium_pct":
            ap.error("--szereg działa tylko z --col coinbase_premium_pct")
        from src.risk.stablecoin_parts import deviations
        s = deviations()[f"sam {a.szereg.upper()}"].reindex(s.index)
    s = s.loc[s.first_valid_index():]
    shifts = np.random.default_rng(0).choice(np.arange(180, len(s) - 180), a.n, replace=False)
    S = {"pełny model": (build_index(panel).set_index("date")[CORE], CORE), "bez miary": (core_without(panel, LAYER[a.col], a.col)[CORE], CORE)}
    S |= {f"przesunięcie {k}": (swap(panel, a.col, pd.Series(np.roll(s.to_numpy(), k), index=s.index)), CORE) for k in shifts}
    T, _, _, _ = compare(S, a.jobs)
    e = T[T["okres"] == "po ETF"].set_index("wariant")["zmiana_pct"]
    base = e["bez miary"] - e["pełny model"]
    kept = np.sort([(e["bez miary"] - e[f"przesunięcie {k}"]) / base for k in shifts])
    out = {"miara": a.col, "szereg": f"sam {a.szereg.upper()}" if a.szereg else a.col, "pelny": float(e["pełny model"]), "bez": float(e["bez miary"]), "n": a.n, "mediana": float(np.median(kept)), "p95": float(np.quantile(kept, .95)), "max": float(kept[-1]),
           "udzial_ponad_50": float((kept >= .5).mean()), "zachowana_czesc": [float(x) for x in kept]}
    print({k: (round(v, 3) if isinstance(v, float) else v) for k, v in out.items() if k != "zachowana_czesc"}); print(np.round(kept, 2))
    json.dump(out, open(os.path.join("data", "processed", "risk", f"swap_placebo_{a.col}{'_' + a.szereg if a.szereg else ''}.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
