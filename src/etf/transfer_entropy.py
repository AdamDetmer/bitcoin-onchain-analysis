"""H6 inną metodą: transfer entropy między tłumem, wielorybami, instytucjami, zwrotem i zmiennością BTC.

TE(X -> Y) = ile bitów o jutrzejszym Y daje dzisiejsze X ponad dzisiejsze Y (Schreiber, 2000). Wykrywa także związki
nieliniowe, których nie widzi spillover z modelu VAR (src.etf.analysis). Dane: dzienne zmiany indeksów grup, zwrot, zmiana
log RV; każda zmienna w 3 równych klasach, osobno w każdym okresie. Istotność i poprawka na obciążenie: bootstrap Markowa
(Dimpfl i Peter, 2013) - Y losowane z własnych przejść, bez związku z X; efektywna TE = TE - średnia z losowań.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny H6: wzrost efektywnej TE(instytucje -> tłum) po 11.01.2024 względem okresu przed nim; p z przesunięć:
    datę podziału przesuwamy cyklicznie po próbie (500 razy) i sprawdzamy, jak często zmiana jest nie mniejsza;
  - pozostałe kierunki opisowo, p z korektą Holma w obrębie okresu (20 kierunków).

Uruchomienie z katalogu głównego repo (CPU, ok. 30 s):
    python -m src.etf.transfer_entropy
Wynik: data/processed/etf_transfer_entropy.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

from src.divergence.index import build_index
from src.risk.long_eval import ETF

OUT = os.path.join("data", "processed", "etf_transfer_entropy.json")
START = pd.Timestamp("2018-06-01")
B, Q = 500, 3
VARS = {"tlum": "tłum", "wieloryby": "wieloryby", "instytucje": "instytucje", "ret": "zwrot BTC", "drv": "zmienność BTC"}


def classes(x: np.ndarray) -> np.ndarray:
    return np.searchsorted(np.quantile(x, [i / Q for i in range(1, Q)]), x, side="right")


def te(y1: np.ndarray, y0: np.ndarray, x0: np.ndarray) -> np.ndarray:
    """Transfer entropy w bitach; wiersze = niezależne losowania."""
    c = y1 * Q * Q + y0 * Q + x0
    n = c.shape[1]
    N = np.stack([np.bincount(r, minlength=Q ** 3) for r in c]).reshape(-1, Q, Q, Q).astype(float) / n
    pyx, py, pyy = N.sum(1, keepdims=True), N.sum((1, 3), keepdims=True), N.sum(3, keepdims=True)
    with np.errstate(divide="ignore", invalid="ignore"):
        t = N * np.log2(N * py / (pyx * pyy))
    return np.nansum(t, axis=(1, 2, 3))


def markov(y: np.ndarray, rng, reps: int) -> np.ndarray:
    P = np.zeros((Q, Q))
    np.add.at(P, (y[:-1], y[1:]), 1)
    C = np.cumsum(P / P.sum(1, keepdims=True), 1)
    u, out = rng.random((reps, len(y))), np.empty((reps, len(y)), int)
    out[:, 0] = rng.choice(y, reps)
    for t in range(1, len(y)):
        out[:, t] = np.minimum((u[:, t][:, None] > C[out[:, t - 1]]).sum(1), Q - 1)
    return out


def effective(x: np.ndarray, y: np.ndarray, rng, reps: int = B) -> tuple[float, float]:
    x, y = classes(x), classes(y)
    real = te(y[None, 1:], y[None, :-1], x[None, :-1])[0]
    s = markov(y, rng, reps)
    null = te(s[:, 1:], s[:, :-1], np.broadcast_to(x[:-1], (reps, len(x) - 1)))
    return float(real - null.mean()), float((1 + (null >= real).sum()) / (1 + reps))


def holm(p: np.ndarray) -> np.ndarray:
    o = np.argsort(p)
    q = np.maximum.accumulate(p[o] * (len(p) - np.arange(len(p))))
    out = np.empty(len(p))
    out[o] = np.minimum(q, 1)
    return out


def main() -> None:
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    I = build_index(panel).set_index("date")[["tlum", "wieloryby", "instytucje"]].diff()
    p = panel.set_index("date")
    D = I.assign(ret=p["log_return"], drv=np.log(p["rv"]).diff()).loc[START:].dropna()
    rng, rows = np.random.default_rng(0), []
    pre, post = D[D.index < ETF], D[D.index >= ETF]
    for name, d in (("przed ETF", pre), ("po ETF", post)):
        r = [{"okres": name, "od": a, "do": b, "te_mbit": 1000 * e, "p": q} for a in VARS for b in VARS if a != b
             for e, q in [effective(d[a].to_numpy(), d[b].to_numpy(), rng)]]
        for x, h in zip(r, holm(np.array([x["p"] for x in r]))):
            x["p_holm"] = float(h)
        rows += r
    # zmiana po ETF: obciążenie TE zależy od długości okresu, więc przy przesunięciach długości zostają te same
    m, n = len(post), len(D)
    def change(k: int, a: str, b: str) -> float:
        x, y = np.roll(D[a].to_numpy(), k), np.roll(D[b].to_numpy(), k)
        f = lambda u, v: te(classes(v)[None, 1:], classes(v)[None, :-1], classes(u)[None, :-1])[0]
        return 1000 * (f(x[n - m:], y[n - m:]) - f(x[:n - m], y[:n - m]))
    shifts = rng.choice(np.arange(30, n - 30), 500, replace=False)
    ch = []
    for a, b in (("instytucje", "tlum"), ("tlum", "instytucje"), ("instytucje", "ret"), ("instytucje", "drv"), ("tlum", "drv")):
        real, null = change(0, a, b), np.array([change(int(k), a, b) for k in shifts])
        ch.append({"od": a, "do": b, "zmiana_mbit": real - null.mean(), "p_wzrost": float((1 + (null >= real).sum()) / 501)})
    json.dump({"te": rows, "zmiana": ch, "n": [len(pre), m]}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    T = pd.DataFrame(rows)
    T["wynik"] = [f"{e:+.1f} ({q:.2f})" for e, q in zip(T["te_mbit"], T["p_holm"])]
    pd.set_option("display.width", 200)
    print("Efektywna TE w milibitach (p Holma), dni:", len(pre), m)
    for o in ("przed ETF", "po ETF"):
        print(o); print(T[T["okres"] == o].pivot(index="od", columns="do", values="wynik").loc[list(VARS), list(VARS)].fillna("").to_string())
    print(pd.DataFrame(ch).round(3).to_string(index=False))


if __name__ == "__main__":
    main()
