"""Wektory postów zamiast skali nastroju (pomysł IV-41; za Chen, Kelly i Xiu): czy w tekście jest informacja, której jedna oś nie łapie.

Posty z Reddita (bez botów, do 300 losowych na dzień) -> all-MiniLM-L6-v2 -> dzienna średnia wektorów -> średnia z 7 dni -> PCA (20 składowych).
PCA, wagi i kara tylko z lat sprzed roku testowego (regresja grzbietowa z osobną karą dla składowych, jak w src.text.narratives).

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: składowe ponad HAR + rynek, log RV z kolejnych 7 dni, lata testu 2021-2026, DM jednostronny (HAC), p < 0,05
    (ten sam cel i horyzont co przy narracjach);
  - pomocniczo: 1 i 30 dni, po ETF; oraz ile składowe wyjaśniają z tonu postów (R2) - czyli czy to w ogóle inna informacja.
Zastrzeżenie: MiniLM uczono na tekstach do ok. 2021 r.

Uruchomienie z katalogu głównego repo:
    python -m src.text.post_vectors --embed     # GPU, ok. 10-15 min
    python -m src.text.post_vectors             # CPU, ok. 1 min
Wynik: data/processed/nlp/post_vectors_daily.parquet, post_vectors.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import time

import numpy as np
import pandas as pd

OUT = os.path.join("data", "processed", "nlp")
VEC = os.path.join(OUT, "post_vectors_daily.parquet")
CAP, K, H = 300, 20, (7, 1, 30)


def embed() -> None:
    import torch
    from transformers import AutoModel, AutoTokenizer
    from src.sentiment.nlp import CORPORA, clean
    from src.text.bots import bot_mask
    from src.text.narratives import MODEL
    make, t0 = CORPORA["reddit"][1], time.time()
    months: dict[str, list[str]] = {}
    for f in glob.glob("data/raw/text/reddit/*.parquet"):
        m = f[-15:-8]
        if m >= "2018-01":
            months.setdefault(m, []).append(f)
    tok = AutoTokenizer.from_pretrained(MODEL)
    net, out, n = AutoModel.from_pretrained(MODEL, dtype=torch.float16).to("cuda").eval(), [], 0
    for m in sorted(months):
        d = pd.concat([pd.read_parquet(f) for f in months[m]], ignore_index=True)
        d["day"] = pd.to_datetime(d["created"]).dt.tz_localize(None).dt.normalize()
        d = d.sample(frac=1, random_state=42).groupby("day").head(2 * CAP)       # losowanie przed droższym filtrem botów
        d = d[~bot_mask(d, "reddit").to_numpy()].copy()
        d["t"] = clean(make(d))
        d = d[d["t"].str.len() >= 10]
        d = d.groupby("day").head(CAP).reset_index(drop=True)
        T, order = d["t"].str[:1500].to_numpy(), np.argsort(d["t"].str.len().to_numpy(), kind="stable")
        V = np.empty((len(d), 384), np.float32)
        with torch.inference_mode():
            for i in range(0, len(d), 512):
                ix = order[i:i + 512]
                b = tok(list(T[ix]), padding=True, truncation=True, max_length=128, return_tensors="pt").to("cuda")
                h, a = net(**b).last_hidden_state.float(), b["attention_mask"][..., None]
                V[ix] = torch.nn.functional.normalize((h * a).sum(1) / a.sum(1), dim=1).cpu().numpy()
        g = pd.DataFrame(V, columns=[f"v{k}" for k in range(384)]).groupby(d["day"])
        out.append(g.mean().assign(n=g.size()))
        n += len(d)
    pd.concat(out).groupby(level=0).first().rename_axis("date").to_parquet(VEC)
    print(f"wektory: {n:,} postów, {time.time() - t0:.0f} s -> {VEC}")


def main() -> None:
    from scipy.stats import norm
    from sklearn.decomposition import PCA
    from src.forecast.features import build
    from src.regimes.evaluation import diebold_mariano
    from src.text.narratives import ETF, ridge
    X, G, _ = build()
    base = X[G["har"] + G["rynek"]]
    lrv = np.log(pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()["rv"])
    Y = pd.DataFrame({h: np.log(np.exp(2 * lrv).rolling(h, min_periods=h).mean().shift(-h)) / 2 for h in H})
    D = pd.read_parquet(VEC)
    V = D.drop(columns="n").where(D["n"] >= 20).asfreq("D").rolling(7, min_periods=5).mean().dropna()
    P = []
    for y in range(2021, 2027):
        p = PCA(K, random_state=0).fit(V[V.index < f"{y}-01-01"])
        S = pd.DataFrame(p.transform(V), index=V.index, columns=[f"pc{k}" for k in range(K)])
        d0 = base.join(S, how="inner").dropna()
        for h in H:
            d = d0.join(Y[h].rename("y")).dropna()
            tr, te = d.index < pd.Timestamp(f"{y}-01-01") - pd.Timedelta(days=h), d.index.year == y
            for tag, cols in (("HAR + rynek", list(base)), ("+ wektory", list(base) + list(S))):
                f = ridge(d.loc[tr, cols].to_numpy(float), d.loc[tr, "y"].to_numpy(), d.loc[te, cols].to_numpy(float), h, K if tag[0] == "+" else 0)
                P.append(pd.DataFrame({"date": d.index[te], "h": h, "model": tag, "e2": (d.loc[te, "y"].to_numpy() - f) ** 2}))
    P, rows = pd.concat(P), []
    for h in H:
        L = P[P["h"] == h].pivot(index="date", columns="model", values="e2")
        for per, x in (("2021–2026", L), ("po ETF", L[L.index >= ETF])):
            t = diebold_mariano(x["+ wektory"], x["HAR + rynek"], lags=max(8, 2 * h))
            rows.append({"h": h, "okres": per, "test": "główny" if (h, per) == (7, "2021–2026") else "", "n": len(x), "zmiana_pct": 100 * (x["+ wektory"].mean() / x["HAR + rynek"].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    S = pd.DataFrame(PCA(K, random_state=0).fit_transform(V), index=V.index)
    tone = pd.read_parquet("data/processed/risk/engagement_daily.parquet")["ton_zwykly"].rolling(7, min_periods=5).mean()
    j = S.join(tone).dropna()
    A = np.c_[np.ones(len(j)), j[list(S)]]
    r2 = 1 - np.var(j["ton_zwykly"] - A @ np.linalg.lstsq(A, j["ton_zwykly"], rcond=None)[0]) / np.var(j["ton_zwykly"])
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print(f"R2 tonu na 20 składowych: {r2:.2f}")
    json.dump({"tests": rows, "r2_tonu": float(r2)}, open(os.path.join(OUT, "post_vectors.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--embed", action="store_true")
    embed() if ap.parse_args().embed else main()
