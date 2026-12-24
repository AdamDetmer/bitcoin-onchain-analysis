"""Udział postów pisanych przez AI po ChatGPT i jakość warstwy tłumu (pomysł IV-36).

Miara: krzywizna prawdopodobieństwa (Fast-DetectGPT, wersja analityczna; Bao i in., 2024). Model językowy ocenia, o ile bardziej prawdopodobny jest
tekst od tego, co sam by w tych miejscach napisał; teksty z modeli mają wyższą krzywiznę niż ludzkie. Model oceniający: Qwen3-4B (już mamy).
Kalibracja bez etykiet: ChatGPT ukazał się 30.11.2022, więc posty z lat 2019 - X 2022 są pisane przez ludzi. Próg = 99. percentyl krzywizny tych
postów w tej samej grupie długości (60-120, 120-250, 250+ słów). Udział "podejrzanych" w miesiącu minus 1% to dolna ocena udziału AI: detektor nie
łapie wszystkiego, a tekst AI poprawiony przez człowieka zwykle przechodzi.

Próba: Reddit (r/Bitcoin, r/BitcoinMarkets, r/CryptoCurrency), bez botów, posty od 60 słów, do 120 na miesiąc, 01.2019 - 12.2026.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: udział podejrzanych od 01.2024 wyższy niż 1% (jednostronnie, bootstrap całych miesięcy), p < 0,05;
    kontrola: w miesiącach 11.2022 - 03.2023 (wczesny ChatGPT) i w kalibracji udział ma być bliski 1%;
  - pomocniczo: czy w miesiącach z większym udziałem ton postów jest słabiej związany z Fear & Greed (Spearman po miesiącach od 2023, dwustronnie).
Zastrzeżenie: styl postów mógł się zmienić także bez AI (moderacja, wymagana długość), więc wynik to górna ocena zmiany stylu "w stronę AI".

Uruchomienie z katalogu głównego repo:
    python -m src.text.ai_share --score         # GPU, ok. 15-20 min
    python -m src.text.ai_share
Wynik: data/processed/nlp/ai_curvature.parquet, ai_share.json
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
SCORES = os.path.join(OUT, "ai_curvature.parquet")
PER_MONTH, BINS = 120, [60, 120, 250, 10_000]
MAX_TOKENS, BATCH = 384, 4


def sample() -> pd.DataFrame:
    from src.sentiment.nlp import CORPORA, clean
    from src.text.bots import bot_mask
    make, parts = CORPORA["reddit"][1], {}
    for f in glob.glob("data/raw/text/reddit/*.parquet"):
        m = f[-15:-8]
        if m < "2019-01":
            continue
        d = pd.read_parquet(f)
        n = make(d).str.count(" ")                                               # zgrubny filtr długości, potem losowanie, na końcu droższy filtr botów
        d = d[n >= BINS[0] - 1].pipe(lambda x: x.sample(min(len(x), 3 * PER_MONTH), random_state=42))
        if d.empty:
            continue
        d = d[~bot_mask(d, "reddit").to_numpy()]
        d["text"] = clean(make(d))
        d["slowa"] = d["text"].str.split().str.len()
        parts.setdefault(m, []).append(d.loc[d["slowa"] >= BINS[0], ["id", "created", "subreddit", "text", "slowa"]])
    S = pd.concat([pd.concat(p).drop_duplicates("text").pipe(lambda x: x.sample(min(len(x), PER_MONTH), random_state=42)).assign(miesiac=m) for m, p in sorted(parts.items())], ignore_index=True)
    print(f"próba: {len(S):,} postów, {S['miesiac'].nunique()} miesięcy, mediana {S['slowa'].median():.0f} słów", flush=True)
    return S


def run_scores() -> None:
    import torch
    from transformers import AutoModelForCausalLM, AutoTokenizer
    from src.llm.classify import MODEL
    S, t0 = sample(), time.time()
    tok = AutoTokenizer.from_pretrained(MODEL)
    tok.padding_side = "right"
    m = AutoModelForCausalLM.from_pretrained(MODEL, dtype=torch.float16, device_map="cuda", attn_implementation="sdpa").eval()
    order, out = np.argsort(S["slowa"].to_numpy(), kind="stable"), np.full(len(S), np.nan)
    with torch.inference_mode():
        for s in range(0, len(S), BATCH):
            ix = order[s:s + BATCH]
            e = tok(S["text"].iloc[ix].tolist(), padding=True, truncation=True, max_length=MAX_TOKENS, return_tensors="pt").to("cuda")
            lg = m(**e).logits
            for r, i in enumerate(ix):                                           # po jednym wierszu: mniej pamięci na rozkład po słowniku
                k = int(e["attention_mask"][r].sum())
                lp = torch.log_softmax(lg[r, :k - 1].float(), -1)
                p, y = lp.exp(), e["input_ids"][r, 1:k]
                mean = (p * lp).sum(-1)
                var = (p * lp ** 2).sum(-1) - mean ** 2
                out[i] = float((lp.gather(1, y[:, None])[:, 0].sum() - mean.sum()) / var.sum().sqrt())
            if (s // BATCH) % 500 == 0:
                print(f"  {s}/{len(S)}, {(time.time() - t0) / 60:.1f} min", flush=True)
    S.assign(krzywizna=out).drop(columns="text").to_parquet(SCORES, index=False)
    print(f"Gotowe: {(time.time() - t0) / 60:.1f} min -> {SCORES}")


def main() -> None:
    from scipy.stats import spearmanr
    S = pd.read_parquet(SCORES).dropna(subset=["krzywizna"])
    S["grupa"] = pd.cut(S["slowa"], BINS, right=False)
    cal = S["miesiac"].between("2019-01", "2022-10")
    S["podejrzany"] = S["krzywizna"] > S["grupa"].astype(str).map(S[cal].groupby(S["grupa"].astype(str))["krzywizna"].quantile(0.99))
    M = S.groupby("miesiac")["podejrzany"].agg(["mean", "size"])
    rng = np.random.default_rng(0)

    def share(a, b):
        x = M.loc[a:b]
        i = rng.integers(0, len(x), (5000, len(x)))
        v = (x["mean"] * x["size"]).to_numpy()[i].sum(1) / x["size"].to_numpy()[i].sum(1)
        return {"od": a, "do": b, "posty": int(x["size"].sum()), "udzial_pct": 100 * float((x["mean"] * x["size"]).sum() / x["size"].sum()), "ci95": [100 * float(q) for q in np.quantile(v, [.025, .975])], "p_ponad_1pct": float((v <= 0.01).mean())}

    rows = [share("2019-01", "2022-10"), share("2022-11", "2023-03"), share("2023-04", "2023-12"), share("2024-01", "2024-12"), share("2025-01", "2025-12"), share("2026-01", "2026-12"), share("2024-01", "2026-12") | {"test": "główny"}]
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")
    t = pd.read_parquet("data/processed/risk/engagement_daily.parquet")["ton_zwykly"]
    d = pd.DataFrame({"ton": t, "fng": p["fng_value"]}).dropna().loc["2023":]
    c = d.groupby(d.index.strftime("%Y-%m")).apply(lambda g: g["ton"].corr(g["fng"], method="spearman"))
    j = pd.concat([c.rename("zwiazek"), M["mean"]], axis=1).dropna()
    r = spearmanr(j["zwiazek"], j["mean"])
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print(f"związek tonu z F&G a udział AI: rho {r.statistic:.2f}, p {r.pvalue:.3f}, n {len(j)}")
    json.dump({"udzialy": rows, "miesiace": {k: float(v) for k, v in M["mean"].items()}, "jakosc": {"rho": float(r.statistic), "p_dwustronne": float(r.pvalue), "n": len(j)}}, open(os.path.join(OUT, "ai_share.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--score", action="store_true")
    run_scores() if ap.parse_args().score else main()
