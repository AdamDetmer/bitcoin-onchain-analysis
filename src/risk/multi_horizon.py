"""Jeden test H8 dla horyzontów 1, 7 i 30 dni naraz zamiast trzech osobnych (Quaedvlieg, 2021).

- średnia przewaga (aSPA): średnia z różnic strat w trzech horyzontach; H0: H8 nie jest średnio lepszy,
- przewaga jednolita (uSPA): najsłabszy horyzont; odrzucenie = H8 lepszy w KAŻDYM horyzoncie.
Strata: łączna FZ0 z poziomów 1/2,5/5%, każdy dzielony średnią stratą odniesienia w okresie (jak src.risk.long_eval).
Prognozy na 7 i 30 dni nakładają się, więc bootstrap jest blokowy (kołowy, blok 60 dni), a statystyki studentyzowane
wariancją z bloków; w bootstrapie ta sama formuła (Götze i Künsch, 1996). Dni wspólne dla trzech horyzontów, wyrównane
po dniu wystawienia prognozy.

USTALONE PRZED URUCHOMIENIEM (24.12.2026): test główny aSPA, H8 (ogon zależny od nastrojów) vs HAR + rynek, po
11.01.2024, jednostronnie, p < 0,05; uSPA i pozostałe okresy pomocniczo; blok 60, dla porównania 30 i 90.
Uwaga: po ETF-ach jest tylko ok. 17 niezależnych bloków 60-dniowych, więc p-wartości są przybliżone.

Uruchomienie z katalogu głównego repo (CPU, kilka sekund):
    python -m src.risk.multi_horizon
Wynik: data/processed/risk/multi_horizon.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

from src.risk.anatomy import PERIODS
from src.risk.long_eval import LEVELS, REF, VAR_ES
from src.risk.placebo import TAIL, _losses

OUT = os.path.join("data", "processed", "risk", "multi_horizon.json")
MULTI = os.path.join("data", "processed", "risk", "var_es_multi.parquet")
H = (1, 7, 30)


def diffs(when) -> pd.DataFrame:
    """Różnice strat w % straty odniesienia; indeks = dzień wystawienia prognozy."""
    one, multi = pd.read_parquet(VAR_ES), pd.read_parquet(MULTI)
    one = one.assign(date=one["date"] - pd.Timedelta(days=1), h=1)
    D = pd.concat([one, multi], ignore_index=True)
    D = D[D["model"].isin([REF, TAIL])].dropna(subset=["r"])
    L = {h: {lv: x[[TAIL, REF]].dropna() for lv, x in _losses(g).items()} for h, g in D.groupby("h")}
    ix = None
    for h in H:
        for x in L[h].values():
            i = x.index[when(x.index)]
            ix = i if ix is None else ix.intersection(i)
    return pd.DataFrame({h: 100 * sum((x[TAIL] - x[REF]).loc[ix] / x[REF].loc[ix].mean() for x in L[h].values()) / len(LEVELS) for h in H})


def _block_var(x: np.ndarray, b: int) -> np.ndarray:
    """Wariancja średniej z nienakładających się bloków; x: (..., n, k), n podzielne przez b."""
    n = x.shape[-2]
    s = x.reshape(*x.shape[:-2], n // b, b, x.shape[-1]).mean(-2)
    return s.var(-2, ddof=1) / (n // b)


def spa(d: np.ndarray, b: int, B: int = 4000, seed: int = 0) -> dict:
    n = len(d) // b * b
    d = d[-n:]
    y = np.column_stack([d, d.mean(1)])                          # ostatnia kolumna = średnia z horyzontów
    m = y.mean(0)
    t = m / np.sqrt(_block_var(y, b))
    rng = np.random.default_rng(seed)
    st = rng.integers(0, n, (B, n // b))
    idx = (st[:, :, None] + np.arange(b)).reshape(B, n) % n
    yb = y[idx]
    tb = (yb.mean(1) - m) / np.sqrt(_block_var(yb, b))
    k = d.shape[1]
    return {"n": n, "srednia_pct": float(m[k]), "t_aSPA": float(t[k]), "p_aSPA": float((tb[:, k] <= t[k]).mean()),
            "najslabszy_t": float(t[:k].max()), "p_uSPA": float((tb[:, :k].max(1) <= t[:k].max()).mean()),
            **{f"h{h}_pct": float(m[i]) for i, h in enumerate(H)}, **{f"p_h{h}": float((tb[:, i] <= t[i]).mean()) for i, h in enumerate(H)}}


def main() -> None:
    rows = []
    for per, when in PERIODS.items():
        d = diffs(when).to_numpy()
        rows += [{"okres": per, "blok": b, **spa(d, b)} for b in (30, 60, 90)]
    # rozmiar testu: ta sama procedura na danych bez efektu (losowe bloki 60 dni z wyśrodkowanych różnic)
    d = diffs(PERIODS["po ETF"]).to_numpy()
    d = d - d.mean(0)
    rng = np.random.default_rng(1)
    size = []
    for s in range(200):
        i = (rng.integers(0, len(d), len(d) // 60 + 1)[:, None] + np.arange(60)).ravel()[:len(d)] % len(d)
        r = spa(d[i], 60, B=400, seed=s)
        size.append((r["p_aSPA"] < .05, r["p_uSPA"] < .05))
    size = np.mean(size, 0)
    json.dump({"tests": rows, "rozmiar_5pct": {"aSPA": size[0], "uSPA": size[1]}}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 230)
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print("Odsetek fałszywych odrzuceń przy 5% (symulacja): aSPA, uSPA =", size)


if __name__ == "__main__":
    main()
