"""Sentyment tekstów gotowymi modelami (etap 1 warstwy NLP, H1): walidacja, ocena korpusów, indeks dzienny.

Modele (Hugging Face), każdy zwraca prawdopodobieństwa: negatywny / neutralny / pozytywny:
- finbert   - ProsusAI/finbert: newsy i raporty finansowe,
- cryptobert - ElKulako/cryptobert: posty o krypto ze StockTwits (na tym zbiorze był trenowany!),
- twitter   - cardiffnlp/twitter-roberta-base-sentiment-latest: ok. 124 mln tweetów.

Kroki:
1. walidacja na StockTwits z etykietami autorów (bearish / neutral / bullish):
       python -m src.sentiment.nlp validate
2. ocena korpusów (losowo maks. DAILY_CAP tekstów na dzień i korpus, tylko angielskie):
       python -m src.sentiment.nlp score --model twitter
   wyniki: data/processed/nlp/<model>/<korpus>_<RRRR-MM>.parquet (wznawialne, miesiąc po miesiącu),
3. indeks dzienny: data/raw/sentiment/nlp_<model>_daily.parquet
       python -m src.sentiment.nlp daily --model twitter

Miara dzienna dla korpusu: snt_<korpus> = średnia (p_pos - p_neg) w dniu, od -1 do +1,
oraz udziały tekstów pozytywnych i negatywnych i liczba ocenionych tekstów.
"""
import argparse
import glob
import os
import re

import numpy as np
import pandas as pd

MODELS = {
    "finbert": "ProsusAI/finbert",
    "cryptobert": "ElKulako/cryptobert",
    "twitter": "cardiffnlp/twitter-roberta-base-sentiment-latest",
}
# wagi tylko w formacie .bin (pickle) -> bezpieczna wersja safetensors z konwersji bota Hugging Face
REVISIONS = {"twitter": "refs/pr/43"}
LABEL_MAP = {"negative": "neg", "bearish": "neg", "neutral": "neu", "positive": "pos", "bullish": "pos"}
OUT_DIR = os.path.join("data", "processed", "nlp")
DAILY_CAP = 3000
MAX_LEN = 128
BATCH = 256
SEED = 42

# korpus -> (wzorzec plików, funkcja tworząca tekst, filtr języka)
RAW = os.path.join("data", "raw", "text")
CORPORA = {
    "bluesky": (f"{RAW}/bluesky/*.parquet", lambda d: d["text"], "langs"),
    "tweets": (f"{RAW}/tweets/2*.parquet", lambda d: d["text"], "detect"),
    "reddit": (f"{RAW}/reddit/*.parquet",
               lambda d: d["title"].fillna("") + ". " + d["selftext"].where(~d["text_removed"], "").fillna(""), None),
    "hackernews": (f"{RAW}/hackernews/*.parquet",
                   lambda d: d["title"].fillna("").where(d["title"].notna(), d["text"].fillna("")), None),
    "cryptovision": (f"{RAW}/cryptovision/*.parquet",
                     lambda d: d["title"].fillna("") + ". " + d["description"].fillna(""), None),
    "guardian": (f"{RAW}/guardian/articles.parquet",
                 lambda d: d["title"].fillna("") + ". " + d["trail"].fillna("").str.replace(r"<[^>]+>", " ", regex=True),
                 None),
}

_URL = re.compile(r"https?://\S+|www\.\S+")
_USER = re.compile(r"@\w+")
_HTML = re.compile(r"<[^>]+>")


def clean(texts: pd.Series) -> pd.Series:
    t = texts.fillna("").astype(str).str.replace(_HTML, " ", regex=True)
    t = t.str.replace(_URL, "http", regex=True).str.replace(_USER, "@user", regex=True)
    return t.str.replace(r"\s+", " ", regex=True).str.strip()


class Scorer:
    def __init__(self, key: str):
        import torch
        from transformers import AutoModelForSequenceClassification, AutoTokenizer
        self.torch = torch
        self.device = "cuda" if torch.cuda.is_available() else "cpu"
        rev = REVISIONS.get(key)
        self.tok = AutoTokenizer.from_pretrained(MODELS[key])
        self.model = AutoModelForSequenceClassification.from_pretrained(
            MODELS[key], revision=rev, use_safetensors=True).to(self.device).eval()
        if self.device == "cuda":
            self.model = self.model.half()
        id2label = {int(i): LABEL_MAP[l.lower()] for i, l in self.model.config.id2label.items()}
        self.order = [next(i for i, l in id2label.items() if l == c) for c in ("neg", "neu", "pos")]

    def __call__(self, texts: list[str]) -> np.ndarray:
        """Prawdopodobieństwa [neg, neu, pos]; teksty sortowane po długości dla szybkości."""
        order = np.argsort([len(t) for t in texts])
        out = np.zeros((len(texts), 3), dtype=np.float32)
        with self.torch.inference_mode():
            for s in range(0, len(texts), BATCH):
                idx = order[s:s + BATCH]
                enc = self.tok([texts[i] or "." for i in idx], padding=True, truncation=True, max_length=MAX_LEN,
                               return_tensors="pt").to(self.device)
                p = self.torch.softmax(self.model(**enc).logits.float(), dim=-1).cpu().numpy()
                out[idx] = p[:, self.order]
        return out


# ---------- 1. walidacja ----------
def validate(models: list[str] | None = None, n_per_class: int = 10_000) -> pd.DataFrame:
    from sklearn.metrics import accuracy_score, f1_score, roc_auc_score
    st = pd.read_parquet(os.path.join(RAW, "stocktwits_labeled.parquet"))
    sample = st.groupby("label_name", group_keys=False).sample(n=n_per_class, random_state=SEED)
    texts = clean(sample["text"]).tolist()
    y = sample["label_name"].map({"bearish": 0, "neutral": 1, "bullish": 2}).to_numpy()
    rows = []
    for key in models or list(MODELS):
        p = Scorer(key)(texts)
        pred = p.argmax(1)
        bb = y != 1                                   # tylko bearish / bullish
        score = p[:, 2] - p[:, 0]
        rows.append({
            "model": key, "dokładność (3 klasy)": accuracy_score(y, pred), "F1 makro (3 klasy)": f1_score(y, pred, average="macro"),
            "AUC bull vs bear": roc_auc_score(y[bb] == 2, score[bb]),
            "dokładność bull vs bear": ((score[bb] > 0) == (y[bb] == 2)).mean(),
            "udział 'neutralny' w predykcjach": (pred == 1).mean(),
        })
        print(rows[-1], flush=True)
    res = pd.DataFrame(rows)
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, "walidacja_stocktwits.csv")
    if os.path.exists(path):                       # dopisujemy do wyników innych modeli
        old = pd.read_csv(path)
        res = pd.concat([old[~old["model"].isin(res["model"])], res], ignore_index=True)
    res.to_csv(path, index=False)
    return res


# ---------- 2. ocena korpusów ----------
def _english(df: pd.DataFrame, text: pd.Series, how: str | None) -> pd.Series:
    if how == "langs":
        return df["langs"].apply(lambda l: l is None or len(l) == 0 or "en" in list(l))
    if how == "detect":
        import py3langid
        return text.apply(lambda t: py3langid.classify(t)[0] == "en" if len(t) > 15 else True)
    return pd.Series(True, index=df.index)


def score_corpus(scorer: Scorer, model_key: str, corpus: str, bot_filter: bool = False) -> None:
    """bot_filter=True: przed losowaniem usuwa posty kont-botów i kampanii (src.text.bots) i zapisuje
    wyniki do <model>_nobots - wersja bez filtra zostaje do porównania."""
    pattern, make_text, lang = CORPORA[corpus]
    out_dir = os.path.join(OUT_DIR, model_key + ("_nobots" if bot_filter else ""))
    os.makedirs(out_dir, exist_ok=True)
    files = sorted(glob.glob(pattern))
    frames = (pd.read_parquet(f) for f in files)
    if corpus in ("guardian",) or len(files) == 1:     # jeden plik -> dzielimy na miesiące
        d = pd.concat(frames)
        frames = (g for _, g in d.groupby(d["created"].dt.to_period("M")))
    current = pd.Period(pd.Timestamp.today(), freq="M")
    rng = np.random.default_rng(SEED)
    by_month: dict[str, list[pd.DataFrame]] = {}
    for d in frames:                                   # reddit ma kilka subredditów w osobnych plikach na miesiąc
        for m, g in d.groupby(d["created"].dt.to_period("M")):
            by_month.setdefault(str(m), []).append(g)
    for month in sorted(by_month):
        path = os.path.join(out_dir, f"{corpus}_{month}.parquet")
        if os.path.exists(path) and pd.Period(month) < current:
            continue
        d = pd.concat(by_month[month], ignore_index=True)
        n_all = d["created"].dt.normalize().value_counts()
        if bot_filter:
            from src.text.bots import bot_mask
            d = d[~bot_mask(d, corpus).to_numpy()]
        if d.empty:
            continue
        d["text_clean"] = clean(make_text(d))
        d = d[d["text_clean"].str.len() >= 3]
        if d.empty:
            continue
        d = d[_english(d, d["text_clean"], lang).to_numpy()]
        if d.empty or "created" not in d:
            continue
        day = d["created"].dt.normalize()
        # losowo maks. DAILY_CAP tekstów na dzień (stałe ziarno -> powtarzalne)
        keep = d.groupby(day, group_keys=False).apply(
            lambda g: g.sample(n=min(len(g), DAILY_CAP), random_state=int(rng.integers(1e9))))
        if keep.empty:
            continue
        p = scorer(keep["text_clean"].tolist())
        out = pd.DataFrame({"created": keep["created"].to_numpy(), "corpus": corpus,
                            "p_neg": p[:, 0], "p_neu": p[:, 1], "p_pos": p[:, 2],
                            "n_day_total": day.loc[keep.index].map(day.value_counts()).to_numpy(),
                            "n_day_all": day.loc[keep.index].map(n_all).to_numpy()})
        out.to_parquet(path, index=False)
        print(f"{model_key} {corpus} {month}: {len(out):,} z {len(d):,} tekstów", flush=True)


# ---------- 3. indeks dzienny ----------
def daily(model_key: str) -> pd.DataFrame:
    """model_key: katalog z ocenami, np. "twitter" albo "twitter_nobots" (z filtrem botów)."""
    files = glob.glob(os.path.join(OUT_DIR, model_key, "*.parquet"))
    d = pd.concat(pd.read_parquet(f) for f in files)
    # Bluesky działa od 02.2023; wcześniejsze daty to posty z ręcznie ustawioną datą (np. import starych tweetów)
    d = d[~((d["corpus"] == "bluesky") & (d["created"] < "2023-02-01"))]
    d["date"] = d["created"].dt.normalize()
    d["s"] = d["p_pos"] - d["p_neg"]
    d["is_pos"] = d[["p_neg", "p_neu", "p_pos"]].to_numpy().argmax(1) == 2
    d["is_neg"] = d[["p_neg", "p_neu", "p_pos"]].to_numpy().argmax(1) == 0
    g = d.groupby(["date", "corpus"]).agg(snt=("s", "mean"), pos=("is_pos", "mean"), neg=("is_neg", "mean"),
                                          n=("s", "size"))
    wide = g.unstack("corpus")
    prefix = {"snt": "snt", "pos": "snt_pos", "neg": "snt_neg", "n": "snt_n"}
    wide.columns = [f"{prefix[m]}_{c}" for m, c in wide.columns]     # np. snt_bluesky, snt_n_bluesky
    wide = wide.sort_index().reset_index()
    out = os.path.join("data", "raw", "sentiment", f"nlp_{model_key}_daily.parquet")
    wide.to_parquet(out, index=False)
    print(f"Indeks dzienny ({model_key}): {len(wide)} dni, {wide.shape[1] - 1} kolumn -> {out}")
    return wide


# ---------- 4. indeks połączony (model wybrany na podstawie walidacji rynkowej) ----------
# Twitter-RoBERTa dla mediów społecznościowych, FinBERT dla newsów (data/processed/nlp/walidacja_rynkowa.csv)
CHOICE = {"bluesky": "twitter", "tweets": "twitter", "reddit": "twitter", "hackernews": "twitter",
          "cryptovision": "finbert", "guardian": "finbert"}
SOCIAL = ["tweets", "reddit", "bluesky"]
MIN_TEXTS = 20          # dni z mniejszą liczbą tekstów -> brak (zbyt zaszumione)


def combined(suffix: str = "") -> pd.DataFrame:
    """Jeden plik do panelu: snt_<korpus> z wybranego modelu + snt_social (media społecznościowe razem).

    snt_social = średnia dostępnych korpusów społecznościowych, każdy standaryzowany względem własnej
    PRZESZŁOŚCI (rosnące okno, min. 60 dni) - korpusy mają różne poziomy bazowe i różne okresy
    (tweety 2012-2023 z luką, Reddit, Bluesky od 2023), więc bez standaryzacji byłyby skoki na styku.
    suffix="_nobots": korpusy społecznościowe z ocen po filtrze botów (wynik nlp_daily_nobots.parquet).
    """
    frames = {}
    for corpus, model in CHOICE.items():
        src = model + (suffix if corpus in SOCIAL else "")
        d = pd.read_parquet(os.path.join("data", "raw", "sentiment", f"nlp_{src}_daily.parquet")).set_index("date")
        if f"snt_{corpus}" not in d:
            continue
        n = d[f"snt_n_{corpus}"]
        frames[f"snt_{corpus}"] = d[f"snt_{corpus}"].where(n >= MIN_TEXTS)
        frames[f"snt_n_{corpus}"] = n
    out = pd.DataFrame(frames).sort_index()
    z = {}
    for c in SOCIAL:
        s = out.get(f"snt_{c}")
        if s is None:
            continue
        past = s.shift(1).expanding(min_periods=60)
        z[c] = ((s - past.mean()) / past.std()).clip(-4, 4)
    zs = pd.DataFrame(z)
    out["snt_social"] = zs.mean(axis=1)
    out["snt_social_n_sources"] = zs.notna().sum(axis=1)
    out = out.reset_index().rename(columns={"index": "date"})
    path = os.path.join("data", "raw", "sentiment", f"nlp_daily{suffix}.parquet")
    out.to_parquet(path, index=False)
    print(f"Indeks połączony: {len(out)} dni -> {path}")
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Sentyment tekstów gotowymi modelami")
    parser.add_argument("step", choices=["validate", "score", "daily", "combined"])
    parser.add_argument("--model", choices=list(MODELS), default="twitter")
    parser.add_argument("--corpora", nargs="+", choices=list(CORPORA), default=list(CORPORA))
    parser.add_argument("--models", nargs="+", choices=list(MODELS), help="validate: tylko te modele")
    parser.add_argument("--bot-filter", action="store_true", help="score/daily/combined: wersja bez botów (src.text.bots)")
    args = parser.parse_args()
    key = args.model + ("_nobots" if args.bot_filter else "")
    if args.step == "validate":
        print(validate(args.models).round(3).to_string(index=False))
    elif args.step == "score":
        scorer = Scorer(args.model)
        for c in args.corpora:
            score_corpus(scorer, args.model, c, bot_filter=args.bot_filter)
        daily(key)
    elif args.step == "daily":
        daily(key)
    else:
        combined("_nobots" if args.bot_filter else "")


if __name__ == "__main__":
    main()
