"""H8 - test placebo: czy wynik daje treść nastrojów, czy tylko elastyczniejszy model.

Model z ogonem zależnym od niezgody ma więcej parametrów niż HAR + rynek i mógłby wygrywać z powodów
niezwiązanych z nastrojami (np. inny kształt ogona, przypadkowy trend). Dlatego podajemy mu "fałszywy tłum":
te same cztery szeregi (tłum, wieloryby, instytucje, rozrzut) przesunięte cyklicznie w czasie o losową
liczbę dni. Przesunięcie zachowuje autokorelację, rozkład i związki między warstwami, a niszczy tylko
zgodność z datami. Całą procedurę (uczenie co miesiąc od 01.2021, prognozy VaR/ES) powtarzamy od zera
dla każdego przesunięcia.

Zasady ustalone przed obejrzeniem wyników (22.12.2026):
  - statystyka główna: zmiana łącznej straty FZ0 (jak src.risk.long_eval) modelu z ogonem zależnym od
    niezgody względem HAR + rynek po 11.01.2024; pozostałe okresy i sama skala - opisowo;
  - przesunięcia: 500 losowych bez powtórzeń, co najmniej 90 dni w każdą stronę (cyklicznie), seed 0;
  - p = (1 + liczba placebo nie gorszych od prawdziwego wyniku) / (1 + liczba placebo).
Dodatkowo (dopisane po pierwszym wyniku rady ekspertów, src.risk.council): ta sama próba dla rady - czy rada
z fałszywym tłumem zyskuje względem rady z kopiami tyle samo co z prawdziwym (sam zysk z mieszania modeli).
To analiza dodana po głównej ocenie H8 - sprawdza jej wiarygodność, nie jest nową hipotezą.

Uruchomienie z katalogu głównego repo (tylko CPU):
    python -m src.risk.placebo [--n 500] [--jobs 10]
Wynik: data/processed/risk/placebo.parquet (wiersz = przesunięcie; shift = 0 to prawdziwe dane)
"""
from __future__ import annotations

import argparse
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.risk.long_eval import ETF, LEVELS, REF, TEST, VAR_ES

warnings.filterwarnings("ignore")
OUT_PATH = os.path.join("data", "processed", "risk", "placebo.parquet")
SCALE = "HAR + rynek + warstwy"
TAIL = V.TAIL_MODELS[SCALE]
MIN_SHIFT = 90


def _data():
    from src.forecast.features import build
    X, groups, T = build()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    r = (100 * panel["log_return"]).loc[X.index.min():]
    refits = list(pd.date_range(V.OOS_START, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]
    return X, groups, T["y1"], r.shift(-1).reindex(X.index), refits, ends


def _losses(D: pd.DataFrame) -> dict[float, pd.DataFrame]:
    from src.regimes.evaluation import fz0_loss
    P = {m: g.set_index("date").sort_index() for m, g in D.groupby("model")}
    return {lv: pd.DataFrame({m: fz0_loss(g["r"], g[f"VaR{lv:g}"], g[f"ES{lv:g}"], lv) for m, g in P.items()})
            for lv in LEVELS}


def one(shift: int, data, ref: dict[float, pd.Series], council_data) -> dict:
    """Cała procedura dla jednego przesunięcia warstw; strata odniesienia (bez warstw) jest wspólna."""
    from src.forecast.models import OLS
    X, groups, y1, rn, refits, ends = data
    X = X.copy()
    X[V.CORE] = np.roll(X[V.CORE].to_numpy(), shift, axis=0)
    V._vol_specs = lambda g: {SCALE: lambda: OLS(g["har"] + g["rynek"] + V.CORE)}
    V.TAIL_MODELS = {SCALE: TAIL}
    D = pd.concat([f for R, Rn in zip(refits, ends) for f in V._vol_step(X, groups, y1, rn, R, Rn)])
    L = _losses(D.dropna(subset=["r"]))
    J = sum(L[lv].join(ref[lv].rename(REF), how="inner") / ref[lv].mean() for lv in LEVELS) / len(LEVELS)
    J = J.dropna()
    row = {"shift": shift}
    for name, d in {"cały": J, "przed": J[J.index < ETF], "po": J[J.index >= ETF], "test": J[J.index >= TEST]}.items():
        for m, key in [(TAIL, "ogon"), (SCALE, "skala")]:
            row[f"{key}_{name}"] = 100 * (d[m].mean() / d[REF].mean() - 1)
    from src.risk.council import crowd_vs_twins                      # rada ekspertów z tym samym (fałszywym) tłumem
    r, Vp, Ep = council_data
    W = D.dropna(subset=["r"]).pivot(index="date", columns="model").reindex(r.index)
    row.update(crowd_vs_twins(r, Vp, Ep, {lv: W[f"VaR{lv:g}"] for lv in LEVELS}, {lv: W[f"ES{lv:g}"] for lv in LEVELS}))
    return row


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=500)
    ap.add_argument("--jobs", type=int, default=10)
    a = ap.parse_args()
    t0 = time.time()
    data = _data()
    X = data[0]
    print(f"Dni: {len(X)}; braki w warstwach: {X[V.CORE].isna().sum().to_dict()}", flush=True)
    D = pd.read_parquet(VAR_ES)
    ref = {lv: s[REF].dropna() for lv, s in _losses(D[D["model"] == REF]).items()}
    from src.risk.council import load
    cd = load()
    real = one(0, data, ref, cd)
    print(f"Prawdziwe dane ({time.time() - t0:.0f} s): ", {k: round(v, 3) for k, v in real.items()}, flush=True)
    if a.n == 0:
        return
    shifts = np.random.default_rng(0).choice(np.arange(MIN_SHIFT, len(X) - MIN_SHIFT + 1), size=a.n, replace=False)
    with_threads = Parallel(n_jobs=a.jobs, verbose=1, backend="loky")
    rows = with_threads(delayed(one)(int(s), data, ref, cd) for s in shifts)
    out = pd.DataFrame([real] + rows)
    out.to_parquet(OUT_PATH, index=False)
    for c in out.columns[1:]:
        pl = out[c].iloc[1:]
        print(f"{c:12s} prawdziwe {out[c].iloc[0]:+.2f}%  placebo: mediana {pl.median():+.2f}%, 5% najlepszych < {pl.quantile(.05):+.2f}%, "
              f"p = {(1 + (pl <= out[c].iloc[0]).sum()) / (1 + len(pl)):.4f}")
    print(f"Gotowe: {time.time() - t0:.0f} s -> {OUT_PATH}")


if __name__ == "__main__":
    main()
