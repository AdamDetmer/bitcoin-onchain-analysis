"""Własny model sentymentu dla rynku krypto (podział czasowy StockTwits, ocena korpusów i walidacja rynkowa).

Zgodny z konwencją src/sentiment/nlp.py oraz notebooka 06:
  - podział czasowy na StockTwits (starsze 80% -> Train, kolejne 10% -> Val, najnowsze 10% -> Test)
    z zachowaniem deduplikacji i zestawieniem ze starym podziałem losowym,
  - ocena korpusów (tweets, bluesky, reddit z filtrem botów src.text.bots.bot_mask PRZED losowaniem
    oraz hackernews; filtr języka; maks. 3000 tekstów dziennie; min. 20 tekstów dziennie)
    do data/processed/nlp/crypto_ft_nobots/ oraz data/raw/sentiment/nlp_crypto_ft_nobots_daily.parquet,
  - walidacja rynkowa na tych samych dniach co Twitter-RoBERTa (korelacja z 7-dniową średnią
    Fear & Greed oraz ze zwrotem tego i następnego dnia).

Uruchomienie z katalogu głównego repo:
    python -m src.sentiment.custom_crypto train --split temporal --train-cap 150000 --epochs 1
    python -m src.sentiment.custom_crypto score --corpora bluesky reddit hackernews tweets
    python -m src.sentiment.custom_crypto market-val
"""
from __future__ import annotations

import argparse
import json
import os
from typing import Any

import joblib
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, roc_auc_score
from sklearn.pipeline import FeatureUnion

from src.sentiment import nlp
from src.sentiment.nlp import LABEL_MAP, MIN_TEXTS, MODELS, REVISIONS, Scorer, clean

STOCKTWITS_PATH = os.path.join("data", "raw", "text", "stocktwits_labeled.parquet")
PANEL_PATH = os.path.join("data", "processed", "sentiment_panel.parquet")
OUT_DIR = os.path.join("models", "crypto_sentiment")
TFIDF_PATH = os.path.join(OUT_DIR, "crypto_tfidf.joblib")
ROBERTA_DIR = os.path.join(OUT_DIR, "roberta_ft")
ROBERTA_TEMPORAL_DIR = os.path.join(OUT_DIR, "roberta_ft_temporal")

CUSTOM_MODEL_KEY = "crypto_ft"
CUSTOM_NOBOTS_KEY = "crypto_ft_nobots"
CUSTOM_DAILY_PATH = os.path.join("data", "raw", "sentiment", f"nlp_{CUSTOM_NOBOTS_KEY}_daily.parquet")

REPORT_MD = os.path.join("reports", "custom_crypto_nlp_report.md")
REPORT_JSON = os.path.join("reports", "custom_crypto_nlp_metrics.json")
MARKET_VAL_CSV = os.path.join("data", "processed", "nlp", "walidacja_rynkowa_crypto_ft.csv")

SEED = 42
LABEL_TO_ID = {"bearish": 0, "neutral": 1, "bullish": 2}


def _load_dedup_stocktwits(path: str = STOCKTWITS_PATH) -> pd.DataFrame:
    df = pd.read_parquet(path)
    df["text_clean"] = clean(df["text"])
    df = df[df["text_clean"].str.len() >= 5].copy()
    df["y"] = df["label_name"].map(LABEL_TO_ID)
    df = df.dropna(subset=["y"]).copy()
    df["y"] = df["y"].astype(int)
    # Zachowuje oryginalną kolejność wpisów w zbiorze i usuwa duplikaty między podzbiorami
    return df.drop_duplicates(subset=["text_clean"], keep="first").reset_index(drop=True)


def _balanced_sample(df: pd.DataFrame, max_total: int, seed: int) -> pd.DataFrame:
    per_cls = max(1, max_total // 3)
    parts = []
    for cls_id, grp in df.groupby("y"):
        take = min(len(grp), per_cls)
        parts.append(grp.sample(n=take, random_state=seed + int(cls_id)))
    return pd.concat(parts, ignore_index=True).sample(frac=1.0, random_state=seed).reset_index(drop=True)


def load_temporal_splits(
    path: str = STOCKTWITS_PATH,
    train_frac: float = 0.80,
    val_frac: float = 0.10,
    test_per_class: int = 10_000,
    val_per_class: int = 3_000,
    train_cap: int = 150_000,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Podział czasowy (kolejnościowy) na StockTwits: starsze -> Train, nowsze -> Val/Test.

    Uwaga: plik StockTwits z Hugging Face nie przechowuje znacznika czasu (patrz
    src/text/stocktwits_labeled.py), więc podział 80%/10%/10% zachowuje oryginalną
    kolejność wierszy ze zbioru bez mieszania przed rozcięciem.
    """
    df = _load_dedup_stocktwits(path)
    n = len(df)
    i1 = int(n * train_frac)
    i2 = int(n * (train_frac + val_frac))

    train_pool = df.iloc[:i1]
    val_pool = df.iloc[i1:i2]
    test_pool = df.iloc[i2:]

    train_df = _balanced_sample(train_pool, train_cap, SEED)
    val_n = min(val_per_class, int(val_pool["y"].value_counts().min()))
    test_n = min(test_per_class, int(test_pool["y"].value_counts().min()))
    val_df = val_pool.groupby("y", group_keys=False).sample(n=val_n, random_state=SEED + 1).reset_index(drop=True)
    test_df = test_pool.groupby("y", group_keys=False).sample(n=test_n, random_state=SEED + 2).reset_index(drop=True)
    return train_df, val_df, test_df


def load_disjoint_splits(
    path: str = STOCKTWITS_PATH,
    test_per_class: int = 10_000,
    val_per_class: int = 3_000,
    train_cap: int = 150_000,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Stary podział losowy (z zachowaną deduplikacją) - punkt odniesienia do porównania."""
    df = _load_dedup_stocktwits(path)
    test_df = df.groupby("y", group_keys=False).sample(n=test_per_class, random_state=SEED)
    rem = df.drop(index=test_df.index)
    val_df = rem.groupby("y", group_keys=False).sample(n=val_per_class, random_state=SEED + 1)
    train_pool = rem.drop(index=val_df.index)
    train_df = _balanced_sample(train_pool, train_cap, SEED + 2)
    return train_df, val_df.reset_index(drop=True), test_df.reset_index(drop=True)


def evaluate_probs(y_true: np.ndarray, probs: np.ndarray, name: str) -> dict[str, Any]:
    """Metryki identyczne jak w src/sentiment/nlp.py validate()."""
    pred = probs.argmax(axis=1)
    bb = y_true != 1
    score = probs[:, 2] - probs[:, 0]
    return {
        "model": name,
        "accuracy_3cls": float(accuracy_score(y_true, pred)),
        "f1_macro_3cls": float(f1_score(y_true, pred, average="macro")),
        "auc_bull_vs_bear": float(roc_auc_score(y_true[bb] == 2, score[bb])),
        "accuracy_bull_vs_bear": float(np.mean((score[bb] > 0) == (y_true[bb] == 2))),
        "neutral_share": float(np.mean(pred == 1)),
    }


# --- 1. Lekki klasyfikator CPU: CryptoTFIDF -------------------------------------------------------

class CryptoTfidfScorer:
    """Klasyfikator [neg, neu, pos] (word + char TF-IDF + LogisticRegression)."""

    def __init__(self) -> None:
        self.vec = FeatureUnion([
            ("word", TfidfVectorizer(ngram_range=(1, 2), min_df=3, max_features=90_000, sublinear_tf=True)),
            ("char", TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5), min_df=5, max_features=60_000, sublinear_tf=True)),
        ])
        self.clf = LogisticRegression(C=1.5, max_iter=400, class_weight="balanced")

    def fit(self, texts: list[str], y: np.ndarray) -> "CryptoTfidfScorer":
        X = self.vec.fit_transform(texts)
        self.clf.fit(X, y)
        return self

    def __call__(self, texts: list[str]) -> np.ndarray:
        X = self.vec.transform(texts)
        return self.clf.predict_proba(X).astype(np.float32)

    def save(self, path: str = TFIDF_PATH) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        joblib.dump(self, path)

    @classmethod
    def load(cls, path: str = TFIDF_PATH) -> "CryptoTfidfScorer":
        return joblib.load(path)


# --- 2. Dostrojony transformer na GPU: CryptoRoBERTa-FT -------------------------------------------

class CryptoRobertaScorer:
    """Wrapper inferencyjny zgodny z interfejsem Scorer(texts) -> ndarray [N, 3]."""

    def __init__(self, model_dir: str | None = None, max_len: int = 128, batch_size: int = 512) -> None:
        import torch
        from transformers import AutoModelForSequenceClassification, AutoTokenizer

        if model_dir is None:
            model_dir = ROBERTA_TEMPORAL_DIR if os.path.exists(ROBERTA_TEMPORAL_DIR) else ROBERTA_DIR
        self.torch = torch
        self.device = "cuda" if torch.cuda.is_available() else "cpu"
        self.max_len = max_len
        self.batch_size = batch_size
        self.tok = AutoTokenizer.from_pretrained(model_dir, local_files_only=True)
        self.model = AutoModelForSequenceClassification.from_pretrained(
            model_dir, local_files_only=True
        ).to(self.device).eval()
        if self.device == "cuda":
            self.model = self.model.half()

    def __call__(self, texts: list[str]) -> np.ndarray:
        order = np.argsort([len(t) for t in texts])
        out = np.zeros((len(texts), 3), dtype=np.float32)
        with self.torch.inference_mode():
            for s in range(0, len(texts), self.batch_size):
                idx = order[s : s + self.batch_size]
                enc = self.tok(
                    [texts[i] or "." for i in idx],
                    padding=True,
                    truncation=True,
                    max_length=self.max_len,
                    return_tensors="pt",
                ).to(self.device)
                logits = self.model(**enc).logits.float()
                out[idx] = self.torch.softmax(logits, dim=-1).cpu().numpy()
        return out


def finetune_roberta(
    train_df: pd.DataFrame,
    out_dir: str = ROBERTA_TEMPORAL_DIR,
    epochs: int = 1,
    batch_size: int = 64,
    lr: float = 2e-5,
    max_len: int = 96,
) -> CryptoRobertaScorer:
    """Dostrajanie Twitter-RoBERTa (z lokalnego cache) na zbalansowanym zbiorze krypto."""
    import torch
    from torch.utils.data import DataLoader, Dataset
    from transformers import AutoModelForSequenceClassification, AutoTokenizer, get_cosine_schedule_with_warmup

    base_name = MODELS["twitter"]
    rev = REVISIONS.get("twitter")
    device = "cuda" if torch.cuda.is_available() else "cpu"
    tok = AutoTokenizer.from_pretrained(base_name, local_files_only=True)
    model = AutoModelForSequenceClassification.from_pretrained(
        base_name, revision=rev, use_safetensors=True, local_files_only=True
    )

    id2label = {int(i): LABEL_MAP[l.lower()] for i, l in model.config.id2label.items()}
    order = [next(i for i, l in id2label.items() if l == c) for c in ("neg", "neu", "pos")]
    if order != [0, 1, 2]:
        with torch.no_grad():
            model.classifier.out_proj.weight.copy_(model.classifier.out_proj.weight[order])
            model.classifier.out_proj.bias.copy_(model.classifier.out_proj.bias[order])
    model.config.id2label = {0: "negative", 1: "neutral", 2: "positive"}
    model.config.label2id = {"negative": 0, "neutral": 1, "positive": 2}
    model.to(device)

    class _TxtDS(Dataset):
        def __init__(self, texts: list[str], labels: np.ndarray) -> None:
            self.texts = texts
            self.labels = labels

        def __len__(self) -> int:
            return len(self.texts)

        def __getitem__(self, i: int) -> tuple[str, int]:
            return self.texts[i], int(self.labels[i])

    def _collate(batch: list[tuple[str, int]]) -> tuple[dict[str, torch.Tensor], torch.Tensor]:
        ts, ys = zip(*batch)
        enc = tok(list(ts), padding=True, truncation=True, max_length=max_len, return_tensors="pt")
        return enc, torch.tensor(ys, dtype=torch.long)

    tr_loader = DataLoader(
        _TxtDS(train_df["text_clean"].tolist(), train_df["y"].values),
        batch_size=batch_size,
        shuffle=True,
        collate_fn=_collate,
    )
    counts = np.bincount(train_df["y"].values, minlength=3).astype(np.float32)
    weights = torch.tensor(counts.sum() / (3.0 * np.maximum(counts, 1.0)), device=device)
    loss_fn = torch.nn.CrossEntropyLoss(weight=weights)

    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=0.01)
    total_steps = max(1, len(tr_loader) * epochs)
    sched = get_cosine_schedule_with_warmup(opt, num_warmup_steps=max(1, total_steps // 10), num_training_steps=total_steps)
    use_amp = device == "cuda"
    scaler = torch.amp.GradScaler("cuda", enabled=use_amp)

    model.train()
    for ep in range(epochs):
        running = 0.0
        for step, (enc, y_b) in enumerate(tr_loader, start=1):
            enc = {k: v.to(device) for k, v in enc.items()}
            y_b = y_b.to(device)
            opt.zero_grad(set_to_none=True)
            with torch.amp.autocast("cuda", enabled=use_amp):
                logits = model(**enc).logits
                loss = loss_fn(logits, y_b)
            scaler.scale(loss).backward()
            scaler.unscale_(opt)
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            scaler.step(opt)
            scaler.update()
            sched.step()
            running += float(loss.item())
            if step % 400 == 0 or step == len(tr_loader):
                print(f"  [CryptoRoBERTa ep {ep+1}/{epochs} step {step}/{len(tr_loader)}] loss={running/step:.4f}", flush=True)

    os.makedirs(out_dir, exist_ok=True)
    model.save_pretrained(out_dir)
    tok.save_pretrained(out_dir)
    return CryptoRobertaScorer(out_dir)


def _score_base_hf(key: str, texts: list[str]) -> np.ndarray:
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer

    sc = Scorer.__new__(Scorer)
    sc.torch = torch
    sc.device = "cuda" if torch.cuda.is_available() else "cpu"
    rev = REVISIONS.get(key)
    sc.tok = AutoTokenizer.from_pretrained(MODELS[key], local_files_only=True)
    sc.model = AutoModelForSequenceClassification.from_pretrained(
        MODELS[key], revision=rev, use_safetensors=True, local_files_only=True
    ).to(sc.device).eval()
    if sc.device == "cuda":
        sc.model = sc.model.half()
    id2label = {int(i): LABEL_MAP[l.lower()] for i, l in sc.model.config.id2label.items()}
    sc.order = [next(i for i, l in id2label.items() if l == c) for c in ("neg", "neu", "pos")]
    return sc(texts)


def run_stocktwits_benchmark(
    split: str = "temporal",
    train_cap: int = 150_000,
    epochs: int = 1,
    skip_train: bool = False,
) -> list[dict[str, Any]]:
    """Trenuje i porównuje modele na podziale czasowym (oraz zapisuje porównanie ze starym losowym)."""
    if split == "temporal":
        train_df, _, test_df = load_temporal_splits(train_cap=train_cap)
        rob_dir = ROBERTA_TEMPORAL_DIR
        tfidf_path = os.path.join(OUT_DIR, "crypto_tfidf_temporal.joblib")
    else:
        train_df, _, test_df = load_disjoint_splits(train_cap=train_cap)
        rob_dir = ROBERTA_DIR
        tfidf_path = TFIDF_PATH

    print(f"Podział StockTwits ({split}) -> Train={len(train_df):,}, Test={len(test_df):,}")

    if not skip_train or not os.path.exists(tfidf_path):
        tfidf = CryptoTfidfScorer().fit(train_df["text_clean"].tolist(), train_df["y"].values)
        tfidf.save(tfidf_path)
    else:
        tfidf = CryptoTfidfScorer.load(tfidf_path)

    if not skip_train or not os.path.exists(rob_dir):
        roberta_ft = finetune_roberta(train_df, out_dir=rob_dir, epochs=epochs)
    else:
        roberta_ft = CryptoRobertaScorer(rob_dir)

    test_texts = test_df["text_clean"].tolist()
    y_test = test_df["y"].values
    rows = [
        evaluate_probs(y_test, tfidf(test_texts), f"crypto_tfidf ({split})"),
        evaluate_probs(y_test, roberta_ft(test_texts), f"crypto_roberta_ft ({split})"),
        evaluate_probs(y_test, _score_base_hf("twitter", test_texts), f"twitter-roberta ({split})"),
        evaluate_probs(y_test, _score_base_hf("finbert", test_texts), f"finbert ({split})"),
    ]
    for r in rows:
        r["split"] = split
        r["n_test"] = int(len(test_df))

    existing = []
    if os.path.exists(REPORT_JSON):
        with open(REPORT_JSON, encoding="utf-8") as fh:
            old = json.load(fh)
            if isinstance(old, list):
                existing = [x for x in old if x.get("split", "random") != split]
    merged = existing + rows
    os.makedirs(os.path.dirname(REPORT_JSON), exist_ok=True)
    with open(REPORT_JSON, "w", encoding="utf-8") as fh:
        json.dump(merged, fh, indent=2, ensure_ascii=False)
    _write_report(stocktwits_rows=merged, market_df=pd.read_csv(MARKET_VAL_CSV) if os.path.exists(MARKET_VAL_CSV) else None)
    return rows


# --- 3. Ocena korpusów wg konwencji src/sentiment/nlp.py ------------------------------------------

def score_corpora(corpora: list[str] | None = None, batch_size: int = 512) -> pd.DataFrame:
    """Ocenia korpusy wg dokładnej konwencji nlp.py do crypto_ft_nobots i buduje indeks dzienny."""
    scorer = CryptoRobertaScorer(ROBERTA_TEMPORAL_DIR if os.path.exists(ROBERTA_TEMPORAL_DIR) else ROBERTA_DIR,
                                 max_len=nlp.MAX_LEN, batch_size=batch_size)
    targets = corpora or ["bluesky", "reddit", "hackernews", "tweets"]
    for c in targets:
        if c in ("tweets", "bluesky", "reddit"):
            # nlp.score_corpus z bot_filter=True zapisuje do data/processed/nlp/crypto_ft_nobots/
            nlp.score_corpus(scorer, CUSTOM_MODEL_KEY, c, bot_filter=True)
        elif c == "hackernews":
            # hackernews nie ma filtru botów w src/text/bots.py -> zapis bezpośrednio do crypto_ft_nobots
            nlp.score_corpus(scorer, CUSTOM_NOBOTS_KEY, c, bot_filter=False)
        else:
            raise ValueError(f"Nieobsługiwany korpus: {c}")
    return nlp.daily(CUSTOM_NOBOTS_KEY)


# --- 4. Walidacja rynkowa na tych samych dniach co Twitter-RoBERTa --------------------------------

def market_validation(
    corpora: tuple[str, ...] = ("tweets", "bluesky", "reddit", "hackernews"),
) -> pd.DataFrame:
    """Porównuje korelacje z Fear & Greed (7 dni) oraz zwrotami dnia t i t+1 na wspólnych dniach."""
    panel = pd.read_parquet(PANEL_PATH).set_index("date")
    fng = panel["fng_value"].rolling(7, min_periods=4).mean()
    ret = panel["log_return"]

    ft = pd.read_parquet(CUSTOM_DAILY_PATH).set_index("date")
    tw_nb = pd.read_parquet(os.path.join("data", "raw", "sentiment", "nlp_twitter_nobots_daily.parquet")).set_index("date")
    tw_all = pd.read_parquet(os.path.join("data", "raw", "sentiment", "nlp_twitter_daily.parquet")).set_index("date")

    rows: list[dict[str, Any]] = []
    for c in corpora:
        ref = tw_all if c == "hackernews" else tw_nb
        ref_label = "twitter (bazowy)" if c == "hackernews" else "twitter_nobots (bazowy)"
        if f"snt_{c}" not in ft or f"snt_{c}" not in ref:
            continue
        sc = ft[f"snt_{c}"].where(ft[f"snt_n_{c}"] >= MIN_TEXTS)
        sr = ref[f"snt_{c}"].where(ref[f"snt_n_{c}"] >= MIN_TEXTS)
        joined = pd.concat({
            "ft": sc,
            "ft7": sc.rolling(7, min_periods=4).mean(),
            "ref": sr,
            "ref7": sr.rolling(7, min_periods=4).mean(),
            "fng": fng,
            "r": ret,
            "r1": ret.shift(-1),
        }, axis=1).dropna()
        if joined.empty:
            continue
        for model_name, k in [("crypto_ft_nobots (własny)", "ft"), (ref_label, "ref")]:
            rows.append({
                "korpus": c,
                "model": model_name,
                "dni_wspolne": int(len(joined)),
                "korelacja_FG_7d": float(joined[f"{k}7"].corr(joined["fng"])),
                "korelacja_zwrot_t": float(joined[k].corr(joined["r"])),
                "korelacja_zwrot_t1": float(joined[k].corr(joined["r1"])),
            })

    out = pd.DataFrame(rows)
    os.makedirs(os.path.dirname(MARKET_VAL_CSV), exist_ok=True)
    out.to_csv(MARKET_VAL_CSV, index=False)

    st_rows = []
    if os.path.exists(REPORT_JSON):
        with open(REPORT_JSON, encoding="utf-8") as fh:
            st_rows = json.load(fh)
    _write_report(stocktwits_rows=st_rows, market_df=out)
    print(out.round(4).to_string(index=False))
    return out


def _write_report(stocktwits_rows: list[dict[str, Any]], market_df: pd.DataFrame | None) -> None:
    os.makedirs(os.path.dirname(REPORT_MD), exist_ok=True)
    lines = [
        "# Benchmark własnego modelu sentymentu krypto (`src/sentiment/custom_crypto.py`)",
        "",
        "## 1. StockTwits: podział czasowy (kolejnościowy) vs stary podział losowy",
        "Uwaga metodologiczna: zbiór StockTwits nie zawiera kolumny z datą (`src/text/stocktwits_labeled.py`), "
        "więc podział czasowy rozcina zdeduplikowane wpisy sekwencyjnie (pierwsze 80% -> nauka, kolejne 10% -> walidacja, ostatnie 10% -> test).",
        "",
        "| Podział | Model | Dokładność (3 kl.) | F1 makro | AUC bull vs bear | Dokładność bull vs bear |",
        "| :--- | :--- | :---: | :---: | :---: | :---: |",
    ]
    for r in stocktwits_rows:
        sp = r.get("split", "random")
        lines.append(
            f"| {sp} | **{r['model']}** | {r['accuracy_3cls']*100:.2f}% | {r['f1_macro_3cls']:.4f} | "
            f"**{r['auc_bull_vs_bear']:.4f}** | {r['accuracy_bull_vs_bear']*100:.2f}% |"
        )

    if market_df is not None and not market_df.empty:
        lines.extend([
            "",
            "## 2. Walidacja rynkowa na wspólnych dniach (`min_texts=20`)",
            "Porównanie z `Twitter-RoBERTa` (`twitter_nobots` dla mediów społecznościowych, `twitter` dla Hacker News) "
            "bez modyfikowania panelu dziennego (`sentiment_panel.parquet`).",
            "",
            "| Korpus | Model | Wspólne dni | Korelacja z F&G (7 dni) | Zwrot dnia t | Zwrot dnia t+1 |",
            "| :--- | :--- | :---: | :---: | :---: | :---: |",
        ])
        for r in market_df.itertuples(index=False):
            lines.append(
                f"| {r.korpus} | **{r.model}** | {r.dni_wspolne} | **{r.korelacja_FG_7d:+.3f}** | "
                f"{r.korelacja_zwrot_t:+.3f} | {r.korelacja_zwrot_t1:+.3f} |"
            )

    with open(REPORT_MD, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser(description="Własny model sentymentu krypto: StockTwits, ocena korpusów i walidacja rynkowa")
    ap.add_argument("cmd", choices=["train", "eval", "score", "market-val"])
    ap.add_argument("--split", choices=["temporal", "random"], default="temporal")
    ap.add_argument("--train-cap", type=int, default=150_000)
    ap.add_argument("--epochs", type=int, default=1)
    ap.add_argument("--corpora", nargs="+", choices=["bluesky", "reddit", "hackernews", "tweets"],
                    default=["bluesky", "reddit", "hackernews", "tweets"])
    ap.add_argument("--batch-size", type=int, default=512)
    args = ap.parse_args()

    if args.cmd in ("train", "eval"):
        run_stocktwits_benchmark(
            split=args.split,
            train_cap=args.train_cap,
            epochs=args.epochs,
            skip_train=(args.cmd == "eval"),
        )
    elif args.cmd == "score":
        score_corpora(args.corpora, batch_size=args.batch_size)
    elif args.cmd == "market-val":
        market_validation()


if __name__ == "__main__":
    main()
