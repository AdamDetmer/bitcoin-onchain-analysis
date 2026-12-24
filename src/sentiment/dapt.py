"""Własny model sentymentu, trzecia próba: najpierw dalsze pretrenowanie na naszych postach, potem destylacja (pomysł IV-42).

Gururangan i in. (2020, "Don't Stop Pretraining"): zanim model uczy się etykiet, uczy się języka dziedziny przez odgadywanie zamaskowanych słów (MLM).
  1. mlm      - enkoder Twitter-RoBERTa, 600 tys. losowych postów krypto (Reddit, Bluesky, Hacker News, tweety) SPRZED 2024-01-01, jedna epoka;
  2. train    - ta sama destylacja co w src.sentiment.distill (te same teksty, etykiety, podział i wybór epoki), start z nowego enkodera;
  3. evaluate - te same dwa warunki co przy drugiej próbie.

USTALONE PRZED URUCHOMIENIEM (24.12.2026): model zastępuje Twitter-RoBERTa w warstwie tłumu tylko, gdy
  (1) po 04.2024 dzienny sentyment jest silniej związany z Fear & Greed (śr. 7 dni) w większości korpusów ORAZ (2) ma wyższe AUC na StockTwits.
Pomocniczo porównanie z uczniem bez dalszego pretrenowania (czy samo DAPT coś daje). To trzecia i ostatnia próba własnego modelu: czwarta
oznaczałaby dobieranie modelu do kryterium.

Uruchomienie z katalogu głównego repo (GPU, ok. 1,5-2 h razem):
    python -m src.sentiment.dapt mlm | train | evaluate | all
Wynik: models/crypto_sentiment/dapt_encoder/, distilled_dapt/, data/processed/nlp/dapt.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import time

import numpy as np
import pandas as pd

from src.sentiment.distill import MAX_LEN, MODEL_DIR, P, _batches, data, score, stocktwits, train
from src.sentiment.nlp import CORPORA, MODELS, OUT_DIR, REVISIONS, clean

ENC, OUT = os.path.join("models", "crypto_sentiment", "dapt_encoder"), os.path.join("models", "crypto_sentiment", "distilled_dapt")
N, CUT, SEED, BATCH = 600_000, pd.Timestamp("2024-01-01"), 42, 32


def texts() -> list[str]:
    from src.text.bots import bot_mask
    parts = []
    for c in ("reddit", "bluesky", "hackernews", "tweets"):
        pat, make, lang = CORPORA[c]
        for f in sorted(glob.glob(pat)):
            d = pd.read_parquet(f)
            d = d[pd.to_datetime(d["created"]).dt.tz_localize(None) < CUT]
            if d.empty:
                continue
            if len(d) > 6000:                                                    # bez dominacji pojedynczych miesięcy
                d = d.sample(6000, random_state=SEED)
            if c != "hackernews":
                d = d[~bot_mask(d, c).to_numpy()]
            if lang == "langs":
                d = d[d["langs"].apply(lambda v: v is None or len(v) == 0 or "en" in list(v)).to_numpy()]
            t = clean(make(d))
            parts.append(t[t.str.len().between(30, 2000)])
    T = pd.concat(parts, ignore_index=True).drop_duplicates()
    print(f"teksty do pretrenowania: {len(T):,}", flush=True)
    return T.sample(min(N, len(T)), random_state=SEED).tolist()


def mlm() -> None:
    import torch
    from transformers import AutoModelForMaskedLM, AutoTokenizer, get_linear_schedule_with_warmup
    torch.manual_seed(SEED)
    T, t0 = texts(), time.time()
    val, T = T[:4000], T[4000:]
    tok = AutoTokenizer.from_pretrained(MODELS["twitter"])
    m = AutoModelForMaskedLM.from_pretrained(MODELS["twitter"], revision=REVISIONS["twitter"], use_safetensors=True, dtype=torch.float32).cuda()
    g = torch.Generator(device="cuda").manual_seed(SEED)

    def loss_of(b):
        e = tok(b, padding=True, truncation=True, max_length=MAX_LEN, return_tensors="pt").to("cuda")
        x, y = e["input_ids"].clone(), e["input_ids"].clone()
        special = (x == tok.pad_token_id) | (x == tok.cls_token_id) | (x == tok.sep_token_id)
        pick = (torch.rand(x.shape, generator=g, device="cuda") < 0.15) & ~special
        y[~pick] = -100
        u = torch.rand(x.shape, generator=g, device="cuda")
        x[pick & (u < 0.8)] = tok.mask_token_id
        r = pick & (u >= 0.8) & (u < 0.9)
        x[r] = torch.randint(4, len(tok) - 1, x.shape, generator=g, device="cuda")[r]
        with torch.autocast("cuda", dtype=torch.float16):
            return m(input_ids=x, attention_mask=e["attention_mask"], labels=y).loss

    def check():
        m.eval()
        g.manual_seed(7)
        with torch.inference_mode():
            v = np.mean([loss_of(val[i:i + 128]).item() for i in range(0, len(val), 128)])
        m.train()
        return float(v)

    B = _batches(np.array([len(t) for t in T]), BATCH, np.random.default_rng(SEED))
    opt = torch.optim.AdamW(m.parameters(), lr=5e-5, weight_decay=0.01)
    sch, amp = get_linear_schedule_with_warmup(opt, int(0.06 * len(B)), len(B)), torch.amp.GradScaler("cuda")
    hist = [check()]
    print(f"MLM przed nauką: {hist[0]:.3f}; kroków {len(B)}", flush=True)
    for k, b in enumerate(B, 1):
        loss = loss_of([T[i] for i in b])
        opt.zero_grad(set_to_none=True)
        amp.scale(loss).backward()
        amp.unscale_(opt)
        torch.nn.utils.clip_grad_norm_(m.parameters(), 1.0)
        amp.step(opt); amp.update(); sch.step()
        if k % 2500 == 0 or k == len(B):
            hist.append(check())
            print(f"  krok {k}/{len(B)}: strata walidacji {hist[-1]:.3f}, {(time.time() - t0) / 60:.1f} min", flush=True)
    m.roberta.save_pretrained(ENC); tok.save_pretrained(ENC)
    json.dump({"walidacja": hist, "teksty": len(T), "min": (time.time() - t0) / 60}, open(os.path.join(ENC, "historia.json"), "w", encoding="utf-8"), indent=1)


def evaluate() -> None:
    from sklearn.metrics import roc_auc_score
    te, s = data()["test"].copy(), stocktwits()
    y = s["label_name"].map({"bearish": 0, "neutral": 1, "bullish": 2}).to_numpy()
    te["Twitter-RoBERTa"] = te["r_pos"] - te["r_neg"]
    te["nauczyciel (LLM)"] = te[P[2]] - te[P[0]]
    st = {"Twitter-RoBERTa": score(MODELS["twitter"], s["text"].tolist(), REVISIONS["twitter"])}
    for n, d in (("uczeń", MODEL_DIR), ("uczeń + DAPT", OUT)):
        p = score(d, te["text"].tolist())
        te[n], st[n] = p[:, 2] - p[:, 0], score(d, s["text"].tolist())
    b = y != 1
    auc = {n: float(roc_auc_score(y[b] == 2, (p[:, 2] - p[:, 0])[b])) for n, p in st.items()}
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    fg, names = panel["fng_value"].rolling(7, min_periods=4).mean().rename("fg"), ["Twitter-RoBERTa", "uczeń", "uczeń + DAPT", "nauczyciel (LLM)"]
    te["day"], rows = te["created"].dt.normalize(), []
    for c, g in te.groupby("corpus"):
        k = g.groupby("day").size()
        d = g.groupby("day")[names].mean()[k >= 8].join(fg, how="inner").dropna()
        rng, diff = np.random.default_rng(0), []
        for _ in range(1000):
            j = d.iloc[((rng.integers(0, len(d), len(d) // 20 + 1)[:, None] + np.arange(20)) % len(d)).ravel()[:len(d)]]
            diff.append(j["uczeń + DAPT"].corr(j["fg"]) - j["Twitter-RoBERTa"].corr(j["fg"]))
        rows.append({"korpus": c, "dni": len(d), **{n: float(d[n].corr(d["fg"])) for n in names}, "ci95": [float(np.quantile(diff, q)) for q in (.025, .975)]})
    M = pd.DataFrame(rows)
    wins = int((M["uczeń + DAPT"] > M["Twitter-RoBERTa"]).sum())
    ok = wins > len(M) / 2 and auc["uczeń + DAPT"] > auc["Twitter-RoBERTa"]
    print(M.round(3).to_string(index=False)); print({k: round(v, 4) for k, v in auc.items()}); print(f"Kryterium: F&G {wins}/{len(M)} korpusów -> {'PRZYJĘTY' if ok else 'ODRZUCONY'}")
    json.dump({"fg": rows, "auc": auc, "wygrane": wins, "korpusy": len(M), "przyjety": bool(ok)}, open(os.path.join(OUT_DIR, "dapt.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["mlm", "train", "evaluate", "all"])
    a = ap.parse_args()
    if a.step in ("mlm", "all"):
        mlm()
    if a.step in ("train", "all"):
        train(2, encoder=ENC, out=OUT)                                           # druga próba miała minimum walidacji po 1. epoce
    if a.step in ("evaluate", "all"):
        evaluate()
