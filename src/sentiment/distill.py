"""Własny model sentymentu krypto: destylacja etykiet LLM do małego modelu (obowiązkowy punkt od promotora).

Nauczyciel: Qwen3-4B (src.llm.classify) - ocenia, czego autor postu spodziewa się po cenie; na StockTwits trafniej
niż Twitter-RoBERTa, ale jest za wolny na miliony postów. Uczeń: Twitter-RoBERTa (125 mln parametrów) douczony na
miękkich etykietach nauczyciela (prawdopodobieństwa bearish / neutral / bullish) dla ok. 190 tys. NASZYCH tekstów.
Poprzednia próba (src.sentiment.custom_crypto) uczyła się na StockTwits i na naszych korpusach nie była lepsza.

Podział czasowy (data wiedzy nauczyciela: 04.2024, notebook 11):
  nauka < 2024-01-01 | walidacja 2024-01-01 - 2024-04-30 (wybór epoki) | test >= 2024-05-01.
Teksty z walidacji i testu, które występują też wcześniej, są usuwane z nauki.

Kryterium przyjęte przed nauką (22.12.2026): model zastępuje Twitter-RoBERTa w warstwie tłumu tylko, gdy
  (1) po 04.2024 dzienny sentyment jest silniej związany z Fear & Greed (śr. 7 dni) w większości korpusów, ORAZ
  (2) ma wyższe AUC bearish/bullish na StockTwits - etykiety pisali ludzie, uczeń ich nie widział.
Zgodność z nauczycielem to tylko kontrola, czy destylacja się udała. Przyszłych zwrotów nie używamy do wyboru.

WYNIK (22.12.2026): ODRZUCONY - warunek (2) spełniony (AUC 0,765 vs 0,701), warunek (1) nie (1 z 4 korpusów).
Po dacie wiedzy sam nauczyciel nie jest silniej związany z Fear & Greed niż Twitter-RoBERTa (notebook 11).

Uruchomienie z katalogu głównego repo (GPU):
    python -m src.sentiment.distill train [--epochs 3]
    python -m src.sentiment.distill teacher     # nauczyciel na tych samych tekstach StockTwits (punkt odniesienia)
    python -m src.sentiment.distill evaluate
Wynik: models/crypto_sentiment/distilled/, data/processed/nlp/distill_*.csv|parquet
"""
from __future__ import annotations

import argparse
import json
import os
import time

import numpy as np
import pandas as pd

from src.sentiment.nlp import MODELS, OUT_DIR, RAW, REVISIONS, clean

MODEL_DIR = os.path.join("models", "crypto_sentiment", "distilled")
VAL, TEST = pd.Timestamp("2024-01-01"), pd.Timestamp("2024-05-01")
P = ["l_p_bear", "l_p_neu", "l_p_bull"]                     # kolejność jak w Twitter-RoBERTa: neg, neu, pos
MAX_LEN, BATCH, LR, SEED = 128, 32, 2e-5, 42
ST_TEACHER = 2000                                           # StockTwits: tekstów na klasę dla nauczyciela


def data() -> dict[str, pd.DataFrame]:
    from src.llm.analysis import merged
    S = merged().dropna(subset=P)
    S = S[S["corpus"].ne("bluesky") | (S["created"] >= "2023-02-01")]      # wcześniejsze daty Bluesky są ręczne
    k = S["text"].str.lower().str.strip()
    va = S[(S["created"] >= VAL) & (S["created"] < TEST)]
    te = S[S["created"] >= TEST]
    held = set(k[va.index]) | set(k[te.index])
    tr = S[(S["created"] < VAL) & ~k.isin(held)]
    tr = tr[~k[tr.index].duplicated()]
    va = va[~k[va.index].isin(set(k[te.index]))]
    return {"train": tr, "val": va, "test": te}


def _batches(lengths: np.ndarray, size: int, rng) -> list[np.ndarray]:
    """Losowe paczki tekstów o podobnej długości (mniej dopełniania = szybciej)."""
    idx = rng.permutation(len(lengths))
    out = []
    for s in range(0, len(idx), size * 64):
        mega = idx[s:s + size * 64]
        mega = mega[np.argsort(lengths[mega], kind="stable")]
        out += [mega[i:i + size] for i in range(0, len(mega), size)]
    return [out[i] for i in rng.permutation(len(out))]


def train(epochs: int, encoder: str | None = None, out: str = MODEL_DIR) -> None:
    """encoder - katalog z enkoderem po dalszym pretrenowaniu (src.sentiment.dapt); głowica zostaje z Twitter-RoBERTa."""
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer, get_linear_schedule_with_warmup
    torch.manual_seed(SEED)
    rng = np.random.default_rng(SEED)
    D = data()
    print({k: len(v) for k, v in D.items()}, flush=True)
    tok = AutoTokenizer.from_pretrained(MODELS["twitter"])
    model = AutoModelForSequenceClassification.from_pretrained(
        MODELS["twitter"], revision=REVISIONS["twitter"], use_safetensors=True, dtype=torch.float32).cuda()
    if encoder:
        from transformers import AutoModel
        model.roberta.load_state_dict(AutoModel.from_pretrained(encoder, add_pooling_layer=False, dtype=torch.float32).state_dict())
    assert [model.config.id2label[i].lower() for i in range(3)] == ["negative", "neutral", "positive"]

    def enc(t):
        return tok(t, padding=True, truncation=True, max_length=MAX_LEN, return_tensors="pt").to("cuda")

    def loss_of(texts, y):
        with torch.autocast("cuda", dtype=torch.float16):
            lg = model(**enc(texts)).logits
        return -(y * torch.log_softmax(lg.float(), -1)).sum(-1)

    X = {k: v["text"].tolist() for k, v in D.items()}
    Y = {k: torch.tensor(v[P].to_numpy(np.float32), device="cuda") for k, v in D.items()}
    L = np.array([len(t) for t in X["train"]])
    steps = epochs * int(np.ceil(len(L) / BATCH))
    decay = [p for n, p in model.named_parameters() if p.ndim > 1]
    plain = [p for n, p in model.named_parameters() if p.ndim <= 1]
    opt = torch.optim.AdamW([{"params": decay, "weight_decay": 0.01}, {"params": plain, "weight_decay": 0.0}], lr=LR)
    sch = get_linear_schedule_with_warmup(opt, int(0.06 * steps), steps)
    amp = torch.amp.GradScaler("cuda")

    def val_loss() -> float:
        model.eval()
        with torch.inference_mode():
            v = [loss_of(X["val"][s:s + 256], Y["val"][s:s + 256]).sum().item() for s in range(0, len(X["val"]), 256)]
        model.train()
        return sum(v) / len(X["val"])

    hist = [{"epoka": 0, "val": val_loss()}]
    print(f"przed nauką: strata walidacji {hist[0]['val']:.4f}", flush=True)
    best, t0, step = np.inf, time.time(), 0
    for ep in range(1, epochs + 1):
        run = []
        for b in _batches(L, BATCH, rng):
            loss = loss_of([X["train"][i] for i in b], Y["train"][torch.as_tensor(b, device="cuda")]).mean()
            opt.zero_grad(set_to_none=True)
            amp.scale(loss).backward()
            amp.unscale_(opt)
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            amp.step(opt); amp.update(); sch.step()
            run.append(loss.detach()); step += 1
            if step % 500 == 0:
                print(f"  epoka {ep} krok {step}/{steps} strata {torch.stack(run[-500:]).mean().item():.4f} "
                      f"{(time.time() - t0) / 60:.1f} min", flush=True)
        v = val_loss()
        hist.append({"epoka": ep, "nauka": torch.stack(run).mean().item(), "val": v})
        print(f"epoka {ep}: nauka {hist[-1]['nauka']:.4f}, walidacja {v:.4f}", flush=True)
        if v < best:
            best = v
            model.save_pretrained(out); tok.save_pretrained(out)
            print("  zapisano (najlepsza walidacja)", flush=True)
    json.dump({"historia": hist, "n": {k: len(v) for k, v in D.items()}, "min": (time.time() - t0) / 60},
              open(os.path.join(out, "historia.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


def score(path: str, texts: list[str], revision: str | None = None) -> np.ndarray:
    """Prawdopodobieństwa [neg, neu, pos] z modelu w katalogu lub z Hugging Face."""
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer
    tok = AutoTokenizer.from_pretrained(path)
    m = AutoModelForSequenceClassification.from_pretrained(path, revision=revision, use_safetensors=True).cuda().eval().half()
    order, out = np.argsort([len(t) for t in texts]), np.zeros((len(texts), 3), np.float32)
    with torch.inference_mode():
        for s in range(0, len(texts), 256):
            i = order[s:s + 256]
            e = tok([texts[j] or "." for j in i], padding=True, truncation=True, max_length=MAX_LEN, return_tensors="pt").to("cuda")
            out[i] = torch.softmax(m(**e).logits.float(), -1).cpu().numpy()
    del m
    torch.cuda.empty_cache()
    return out


def stocktwits(n: int = 10_000) -> pd.DataFrame:
    """Ta sama próba co w nlp.validate: po n tekstów na klasę, etykiety autorów."""
    st = pd.read_parquet(os.path.join(RAW, "stocktwits_labeled.parquet"))
    s = st.groupby("label_name", group_keys=False).sample(n=n, random_state=SEED).reset_index(drop=True)
    s["text"] = clean(s["text"])
    return s


def teacher() -> None:
    from src.llm.classify import LLM, SENT
    s = stocktwits()
    s = s.groupby("label_name", group_keys=False).head(ST_TEACHER)
    r = LLM().label_probs([SENT.format(text=t[:600]) for t in s["text"]], "sent")
    r.index = s.index
    r.to_parquet(os.path.join(OUT_DIR, "distill_teacher_stocktwits.parquet"))
    print(f"nauczyciel: {len(r)} tekstów StockTwits", flush=True)


def evaluate() -> None:
    from sklearn.metrics import accuracy_score, f1_score, roc_auc_score
    te = data()["test"].copy()
    te["Twitter-RoBERTa"] = te["r_pos"] - te["r_neg"]
    te["nauczyciel (LLM)"] = te["l_p_bull"] - te["l_p_bear"]
    pr = {"Twitter-RoBERTa": te[["r_neg", "r_neu", "r_pos"]].to_numpy(), "nauczyciel (LLM)": te[P].to_numpy()}
    s = stocktwits()
    y = s["label_name"].map({"bearish": 0, "neutral": 1, "bullish": 2}).to_numpy()
    ps = {"Twitter-RoBERTa": score(MODELS["twitter"], s["text"].tolist(), REVISIONS["twitter"])}
    for name, d in {"uczeń (własny)": MODEL_DIR, "poprzedni własny (StockTwits)": os.path.join("models", "crypto_sentiment", "roberta_ft")}.items():
        p = score(d, te["text"].tolist())
        te[name], pr[name] = p[:, 2] - p[:, 0], p
        ps[name] = score(d, s["text"].tolist())
    models = ["Twitter-RoBERTa", "poprzedni własny (StockTwits)", "uczeń (własny)", "nauczyciel (LLM)"]

    # 1. czy destylacja się udała: zgodność z nauczycielem na tekstach po jego dacie wiedzy
    T = pr["nauczyciel (LLM)"].argmax(1)
    rows = []
    for c, ix in {**te.groupby("corpus").indices, "razem": np.arange(len(te))}.items():
        for m in models[:-1]:
            rows.append({"korpus": c, "model": m, "n": len(ix), "korelacja": np.corrcoef(te[m].to_numpy()[ix], te["nauczyciel (LLM)"].to_numpy()[ix])[0, 1],
                         "dokładność": accuracy_score(T[ix], pr[m][ix].argmax(1)), "F1 makro": f1_score(T[ix], pr[m][ix].argmax(1), average="macro")})
    A = pd.DataFrame(rows)

    # 2. etykiety ludzi (StockTwits): uczeń ich nie widział; na podpróbie nauczyciela - wszyscy na tych samych tekstach
    tp = os.path.join(OUT_DIR, "distill_teacher_stocktwits.parquet")
    sub = None
    if os.path.exists(tp):
        t = pd.read_parquet(tp)
        sub = t.index.to_numpy()
        full = np.full((len(s), 3), np.nan, np.float32)
        full[sub] = t[["p_bear", "p_neu", "p_bull"]].to_numpy()
        ps["nauczyciel (LLM)"] = full
    rows = []
    for lab, ix in [("pełna", np.arange(len(s)))] + ([("wspólna z nauczycielem", sub)] if sub is not None else []):
        for m in models:
            if m not in ps or np.isnan(ps[m][ix]).any():
                continue
            p, yy = ps[m][ix], y[ix]
            bb, sc = yy != 1, p[:, 2] - p[:, 0]
            rng = np.random.default_rng(0)
            boot = [roc_auc_score(yy[bb][j] == 2, sc[bb][j]) for j in (rng.integers(0, bb.sum(), bb.sum()) for _ in range(300))]
            rows.append({"próba": lab, "model": m, "n": len(ix), "AUC bull vs bear": roc_auc_score(yy[bb] == 2, sc[bb]), "AUC 2,5%": np.quantile(boot, .025),
                         "AUC 97,5%": np.quantile(boot, .975), "dokładność (3 kl.)": accuracy_score(yy, p.argmax(1)), "F1 makro": f1_score(yy, p.argmax(1), average="macro")})
    B = pd.DataFrame(rows)

    # 3. ocena rynkowa po dacie wiedzy: dzienna średnia vs Fear & Greed (7 dni) i zwrot; różnica korelacji z bootstrapu blokowego
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    mk = pd.DataFrame({"F&G": panel["fng_value"].rolling(7, min_periods=4).mean(), "zwrot t": panel["log_return"], "zwrot t+1": panel["log_return"].shift(-1)})
    te["day"] = te["created"].dt.normalize()
    rows = []
    for c, g in te.groupby("corpus"):
        n = g.groupby("day").size()
        d = g.groupby("day")[models].mean()[n >= 8].join(mk, how="inner").dropna()
        r = {k: d[models].corrwith(d[k]) for k in mk}
        rng = np.random.default_rng(0)
        diffs = []
        for _ in range(1000):                                # bloki 20-dniowe: sentyment i F&G są trwałe
            st0 = rng.integers(0, len(d), len(d) // 20 + 1)
            j = d.iloc[((st0[:, None] + np.arange(20)) % len(d)).ravel()[:len(d)]]
            diffs.append(j["uczeń (własny)"].corr(j["F&G"]) - j["Twitter-RoBERTa"].corr(j["F&G"]))
        for m in models:
            rows.append({"korpus": c, "model": m, "dni": len(d), **{k: r[k][m] for k in mk},
                         "uczeń − RoBERTa (F&G), 95% CI": f"{np.quantile(diffs, .025):+.2f} … {np.quantile(diffs, .975):+.2f}" if m == "uczeń (własny)" else ""})
    M = pd.DataFrame(rows)
    for n, d in (("agreement", A), ("stocktwits", B), ("market", M)):
        d.to_csv(os.path.join(OUT_DIR, f"distill_{n}.csv"), index=False)
        print(f"\n== {n}\n{d.round(3).to_string(index=False)}", flush=True)
    W = M.pivot(index="korpus", columns="model", values="F&G")
    wins = int((W["uczeń (własny)"] > W["Twitter-RoBERTa"]).sum())
    a = B[B["próba"] == "pełna"].set_index("model")["AUC bull vs bear"]
    ok = wins > len(W) / 2 and a["uczeń (własny)"] > a["Twitter-RoBERTa"]
    print(f"\nKryterium: F&G lepsze w {wins}/{len(W)} korpusach; AUC StockTwits {a['uczeń (własny)']:.3f} vs {a['Twitter-RoBERTa']:.3f} -> {'PRZYJĘTY' if ok else 'ODRZUCONY'}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["train", "teacher", "evaluate"])
    ap.add_argument("--epochs", type=int, default=3)
    a = ap.parse_args()
    {"train": lambda: train(a.epochs), "teacher": teacher, "evaluate": evaluate}[a.step]()
