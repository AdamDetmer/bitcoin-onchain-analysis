"""Narracje w wiadomościach krypto (H2): czy to, O CZYM się pisze, zapowiada zmienność BTC.

Kroki jak w BERTopic (Grootendorst, 2022), złożone z bibliotek, które już mamy: wektory zdań (all-MiniLM-L6-v2) -> PCA ->
k-średnich -> słowa kluczowe tematu z c-TF-IDF. Dane: nagłówki Crypto News (cryptovision), 2018 - VIII 2025.
Dzienny udział każdego z 40 tematów, średnia z 7 dni.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: czy udziały tematów poprawiają prognozę log RV z kolejnych 7 dni ponad HAR + rynek (regresja grzbietowa,
    kara z ostatnich 20% próby uczącej); lata testu 2021-2025, DM jednostronny (HAC), p < 0,05. Tematy, wagi i kara dla roku
    Y pochodzą tylko z danych sprzed Y;
  - pomocniczo: horyzonty 1 i 30 dni, okres po 11.01.2024;
  - opisowo: tematy z całej próby; dla każdego regresja log RV z kolejnych 7 dni na udziale tematu, z kontrolą HAR + rynek
    (t HAC, korekta Holma na 40 tematów), oraz jak udział zmienia się w tygodniu, w którym rośnie zmienność;
  - tematy mają własną karę (skala z próby walidacyjnej); dodane po próbie na losowych wektorach, przed prawdziwymi danymi;
  - K = 40 i pozostałe ustawienia bez zmian po obejrzeniu wyników.
Zastrzeżenie: MiniLM uczono na tekstach do ok. 2021 r., więc wektory mogą nieść ślad wiedzy z tego okresu.

Uruchomienie z katalogu głównego repo:
    python -m src.text.narratives --embed      # wektory, GPU, kilka minut (raz; cache)
    python -m src.text.narratives              # reszta, CPU, ok. 1 min
    python -m src.text.narratives --fake       # próba na losowych wektorach
Wynik: data/processed/nlp/narratives.json, narratives_daily.parquet
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import time

import numpy as np
import pandas as pd
from scipy.stats import norm
from sklearn.cluster import MiniBatchKMeans
from sklearn.decomposition import PCA
from sklearn.feature_extraction.text import CountVectorizer

MODEL = "sentence-transformers/all-MiniLM-L6-v2"
OUT = os.path.join("data", "processed", "nlp")
VEC = os.path.join(OUT, "narratives_vectors.npz")
K, YEARS, H, MIN_NEWS = 40, (2021, 2022, 2023, 2024, 2025), (7, 1, 30), 5
ETF = pd.Timestamp("2024-01-11")


def news() -> pd.DataFrame:
    d = pd.concat([pd.read_parquet(f, columns=["created", "title"]) for f in sorted(glob.glob("data/raw/text/cryptovision/*.parquet"))])
    d["date"] = pd.to_datetime(d["created"], utc=True).dt.tz_localize(None).dt.normalize()
    d["title"] = d["title"].fillna("").str.strip()
    d = d[(d["date"] >= "2018-01-01") & (d["title"].str.len() > 10)].drop_duplicates(["date", "title"])
    return d.sort_values(["date", "title"])[["date", "title"]].reset_index(drop=True)


def embed(N: pd.DataFrame) -> None:
    import torch
    from transformers import AutoModel, AutoTokenizer
    t0, tok = time.time(), AutoTokenizer.from_pretrained(MODEL)
    m = AutoModel.from_pretrained(MODEL, dtype=torch.float16).to("cuda").eval()
    T, order, V = N["title"].to_numpy(), np.argsort(N["title"].str.len().to_numpy(), kind="stable"), np.empty((len(N), 384), np.float16)
    with torch.inference_mode():
        for i in range(0, len(N), 512):
            ix = order[i:i + 512]
            b = tok(list(T[ix]), padding=True, truncation=True, max_length=64, return_tensors="pt").to("cuda")
            h, a = m(**b).last_hidden_state.float(), b["attention_mask"][..., None]
            V[ix] = torch.nn.functional.normalize((h * a).sum(1) / a.sum(1), dim=1).cpu().numpy()
    np.savez_compressed(VEC, V=V, n=len(N))
    print(f"Wektory: {V.shape}, {time.time() - t0:.0f} s -> {VEC}")


def topics(V: np.ndarray, fit: np.ndarray) -> np.ndarray:
    """Tematy dopasowane na wierszach `fit`, przypisane wszystkim nagłówkom."""
    p = PCA(50, random_state=0).fit(V[fit])
    Z = p.transform(V)
    return MiniBatchKMeans(K, random_state=0, n_init=5, batch_size=4096).fit(Z[fit]).predict(Z)


def shares(N: pd.DataFrame, lab: np.ndarray) -> pd.DataFrame:
    C = pd.crosstab(N["date"], lab).reindex(columns=range(K), fill_value=0)
    C = C.reindex(pd.date_range(C.index.min(), C.index.max()), fill_value=0).rolling(7, min_periods=7).sum()
    C = C[C.sum(1) >= MIN_NEWS]
    return np.log((C + 0.5).div(C.sum(1) + 0.5 * K, axis=0)).add_prefix("t")


def keywords(N: pd.DataFrame, lab: np.ndarray, top: int = 6) -> list[str]:
    cv = CountVectorizer(stop_words="english", min_df=20, token_pattern=r"(?u)\b[a-zA-Z][a-zA-Z0-9]+\b")
    M = cv.fit_transform(N["title"])
    X = np.vstack([np.asarray(M[lab == k].sum(0)).ravel() for k in range(K)]).astype(float)
    tf = X / np.maximum(X.sum(1, keepdims=True), 1)
    W = tf * np.log(1 + X.sum() / K / np.maximum(X.sum(0), 1))
    w = np.array(cv.get_feature_names_out())
    return [", ".join(w[np.argsort(-W[k])[:top]]) for k in range(K)]


def ridge(A, y, B, gap, extra=0):
    """extra = ile ostatnich kolumn (tematy) ma własną, co najmniej tak samo silną karę; też z próby walidacyjnej."""
    mu, sd = A.mean(0), A.std(0) + 1e-9
    A, B, m = (A - mu) / sd, (B - mu) / sd, y.mean()
    f = lambda X, t, l: np.linalg.solve(X.T @ X + l * len(X) * np.eye(X.shape[1]), X.T @ (t - t.mean()))
    c = int(.8 * len(A))
    g = 10.0 ** np.arange(-4, 2.1, .5)
    best = None
    for w in ((1, .3, .1, .03, .001) if extra else (1,)):        # skala tematów: mniejsza = silniejsza kara
        z = np.ones(A.shape[1])
        if extra:
            z[-extra:] = w
        for l in g:
            e = np.mean((A[c:] * z @ f(A[:c - gap] * z, y[:c - gap], l) + y[:c - gap].mean() - y[c:]) ** 2)
            if best is None or e < best[0]:
                best = (e, l, z)
    _, l, z = best
    return B * z @ f(A * z, y, l) + m


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--embed", action="store_true")
    ap.add_argument("--fake", action="store_true")
    a = ap.parse_args()
    t0, N = time.time(), news()
    if a.embed:
        return embed(N)
    if a.fake:
        V = np.random.default_rng(0).standard_normal((len(N), 384)).astype(np.float32)
    else:
        z = np.load(VEC)
        assert int(z["n"]) == len(N), "Nagłówki się zmieniły - policz wektory od nowa (--embed)"
        V = z["V"].astype(np.float32)
    from src.forecast.features import build
    from src.regimes.evaluation import diebold_mariano
    X, G, _ = build()
    base = X[G["har"] + G["rynek"]]
    lrv = np.log(pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()["rv"])
    Y = pd.DataFrame({h: np.log(np.exp(2 * lrv).rolling(h, min_periods=h).mean().shift(-h)) / 2 for h in H})
    print(f"Nagłówki: {len(N)}, dni: {N['date'].nunique()}", flush=True)

    P = []
    for y in YEARS:
        S = shares(N, topics(V, (N["date"] < f"{y}-01-01").to_numpy()))
        D = base.join(S, how="inner").dropna()
        for h in H:
            d = D.join(Y[h].rename("y")).dropna()
            tr, te = d.index < pd.Timestamp(f"{y}-01-01") - pd.Timedelta(days=h), d.index.year == y
            for tag, cols in (("HAR + rynek", list(base)), ("+ narracje", list(base) + list(S))):
                f = ridge(d.loc[tr, cols].to_numpy(float), d.loc[tr, "y"].to_numpy(), d.loc[te, cols].to_numpy(float), h, K if tag == "+ narracje" else 0)
                P.append(pd.DataFrame({"date": d.index[te], "h": h, "model": tag, "e2": (d.loc[te, "y"].to_numpy() - f) ** 2}))
    P = pd.concat(P)
    tests = []
    for h in H:
        L = P[P["h"] == h].pivot(index="date", columns="model", values="e2")
        for per, x in (("2021–2025", L), ("po ETF", L[L.index >= ETF]), ("2021–2023", L[L.index.year <= 2023])):
            t = diebold_mariano(x["+ narracje"], x["HAR + rynek"], lags=max(8, 2 * h))
            tests.append({"h": h, "okres": per, "n": len(x), "zmiana_mse_pct": 100 * (x["+ narracje"].mean() / x["HAR + rynek"].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})

    # opis: tematy z całej próby
    from statsmodels.regression.linear_model import OLS
    lab = topics(V, np.ones(len(N), bool))
    S, kw = shares(N, lab), keywords(N, lab)
    past = (Y[7] - lrv.rolling(7).mean()).shift(7)               # wzrost zmienności w ostatnich 7 dniach
    D = base.join(S, how="inner").join(Y[7].rename("y")).join(past.rename("past")).dropna()
    Zb = (D[list(base)] - D[list(base)].mean()) / D[list(base)].std()
    des = []
    for k in range(K):
        s = (D[f"t{k}"] - D[f"t{k}"].mean()) / D[f"t{k}"].std()
        r = OLS(D["y"].to_numpy(), np.column_stack([np.ones(len(D)), Zb, s])).fit(cov_type="HAC", cov_kwds={"maxlags": 14})
        q = OLS(s.diff(7).dropna().to_numpy(), np.column_stack([np.ones(len(s) - 7), D["past"].iloc[7:]])).fit(cov_type="HAC", cov_kwds={"maxlags": 14})
        des.append({"temat": kw[k], "udzial_pct": 100 * float((lab == k).mean()), "przed_t": float(r.tvalues[-1]), "przed_p": float(r.pvalues[-1]), "przed_beta": float(r.params[-1]), "po_t": float(q.tvalues[-1]), "po_p": float(q.pvalues[-1])})
    des = pd.DataFrame(des)
    for c in ("przed_p", "po_p"):
        o = np.argsort(des[c].to_numpy())
        q = np.minimum(np.maximum.accumulate(des[c].to_numpy()[o] * (K - np.arange(K))), 1)
        des.loc[des.index[o], c + "_holm"] = q
    pd.set_option("display.width", 220); pd.set_option("display.max_colwidth", 80)
    print(pd.DataFrame(tests).round(3).to_string(index=False))
    print(des.sort_values("przed_p").head(12).round(3).to_string(index=False)); print(des.sort_values("po_p").head(10)[["temat", "po_t", "po_p_holm"]].round(3).to_string(index=False))
    if a.fake:
        return print(f"Próba: {time.time() - t0:.0f} s, nic nie zapisano")
    S.columns = [f"t{k}" for k in range(K)]
    S.to_parquet(os.path.join(OUT, "narratives_daily.parquet"))
    json.dump({"tests": tests, "tematy": des.to_dict("records"), "dni": len(D)}, open(os.path.join(OUT, "narratives.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    print(f"Gotowe: {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
