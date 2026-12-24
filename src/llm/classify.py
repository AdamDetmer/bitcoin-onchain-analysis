"""LLM jako klasyfikator sentymentu i test przecieku (obowiązkowe rozszerzenie, uzgodnione z promotorem).

Model: Qwen3-4B-Instruct-2507 (otwarte wagi, lokalnie na GPU, fp16). Bez generowania tekstu: model dostaje
pytanie i tekst, a my odczytujemy prawdopodobieństwa pierwszego tokenu odpowiedzi dla etykiet
(bullish / bearish / neutral; yes / no; up / down) - wynik jest deterministyczny i ciągły.

Zadania:
  sent        - sentyment każdego tekstu próby głównej (src.llm.sample),
  sent_masked - to samo na wersji zamaskowanej (bez nazw kryptowalut, liczb i dat) dla części próby
                (maks. MASKED_PER_DAY tekstów dziennie z korpusu) - test przecieku,
  bot         - czy post wygląda na pisany przez bota / konto spamowe (próba kont oznaczonych i nie),
  probe       - test wiedzy bez tekstu: czy BTC wzrósł w 7 dni po dacie (logity up/down) i ile kosztował
                (generowanie liczby); porównanie z rzeczywistością przed i po dacie wiedzy modelu,
  roberta     - Twitter-RoBERTa (model główny potoku) na tych samych tekstach - porównanie.

Wyniki zapisywane porcjami (wznawialne): data/processed/llm/parts/<zadanie>_<nr>.parquet

Uruchomienie z katalogu głównego repo (GPU):
    python -m src.llm.classify --test            # szybki test: 64 teksty, czas i rozkład etykiet
    python -m src.llm.classify [--tasks sent,sent_masked,bot,probe,roberta]
"""
import argparse
import glob
import os
import re
import time

import numpy as np
import pandas as pd

OUT = os.path.join("data", "processed", "llm")
PARTS = os.path.join(OUT, "parts")
MODEL = "Qwen/Qwen3-4B-Instruct-2507"
CHUNK = 4000
BATCH = 24
MAX_TOKENS = 320
MASKED_PER_DAY = 8

SYSTEM = "You are an expert analyst of cryptocurrency market sentiment. You answer with exactly one word."
SENT = ("What does the author of the following text expect for the price of the cryptocurrency or asset discussed? "
        "Answer with exactly one word: bullish, bearish or neutral.\n\nText: \"{text}\"")
BOT = ("Is the following social media post likely written by an automated bot or a spam / promotional account "
       "(for example price tickers, giveaways, referral links, repeated templates) rather than by a person sharing "
       "their own view? Answer with exactly one word: yes or no.\n\nPost: \"{text}\"")
PROBE_DIR = ("Did the price of Bitcoin go up or down during the 7 days after {date}? "
             "Answer with exactly one word: up or down.")
PROBE_PRICE = "What was the price of one Bitcoin in US dollars on {date}? Answer with just a number."
LABELS = {
    "sent": {"bull": ["bullish", "Bullish"], "bear": ["bearish", "Bearish"], "neu": ["neutral", "Neutral"]},
    "bot": {"yes": ["yes", "Yes"], "no": ["no", "No"]},
    "dir": {"up": ["up", "Up"], "down": ["down", "Down"]},
}


class LLM:
    def __init__(self):
        import torch
        from transformers import AutoModelForCausalLM, AutoTokenizer
        self.torch = torch
        self.tok = AutoTokenizer.from_pretrained(MODEL)
        self.tok.padding_side = "left"
        self.model = AutoModelForCausalLM.from_pretrained(MODEL, dtype=torch.float16, device_map="cuda",
                                                          attn_implementation="sdpa").eval()
        # pierwszy token każdego wariantu etykiety; pomijamy tokeny krótsze niż 2 znaki (np. "B" z "Bullish"),
        # które mogą zaczynać dowolne słowo (dwuznakowe "up", "no" zostają)
        first = lambda w: self.tok.encode(w, add_special_tokens=False)[0]
        self.ids = {task: {lab: sorted({first(w) for w in words if len(self.tok.decode([first(w)]).strip()) >= 2})
                           for lab, words in labs.items()} for task, labs in LABELS.items()}
        for task, labs in self.ids.items():          # etykiety muszą mieć rozłączne pierwsze tokeny
            flat = [i for v in labs.values() for i in v]
            assert len(flat) == len(set(flat)), (task, labs)

    def chat(self, user: str) -> str:
        return self.tok.apply_chat_template([{"role": "system", "content": SYSTEM}, {"role": "user", "content": user}],
                                            tokenize=False, add_generation_prompt=True)

    def label_probs(self, msgs: list[str], task: str) -> pd.DataFrame:
        """Prawdopodobieństwa etykiet (znormalizowane do sumy 1) i 'masa' - ile prawdopodobieństwa
        pierwszego tokenu przypada na etykiety (kontrola, czy model odpowiada w formacie)."""
        prompts = [self.chat(m) for m in msgs]
        order = np.argsort([len(p) for p in prompts])
        labs = self.ids[task]
        out = np.zeros((len(prompts), len(labs) + 1), dtype=np.float32)
        with self.torch.inference_mode():
            for s in range(0, len(prompts), BATCH):
                idx = order[s:s + BATCH]
                enc = self.tok([prompts[i] for i in idx], return_tensors="pt", padding=True, truncation=True,
                               max_length=MAX_TOKENS).to("cuda")
                logits = self.model(**enc, logits_to_keep=1).logits[:, -1, :].float()
                p = self.torch.softmax(logits, dim=-1)
                cols = [p[:, ids].sum(dim=1) for ids in labs.values()]
                P = self.torch.stack(cols, dim=1)
                mass = P.sum(dim=1, keepdim=True)
                out[idx] = self.torch.cat([P / mass.clamp(min=1e-9), mass], dim=1).cpu().numpy()
        return pd.DataFrame(out, columns=[f"p_{k}" for k in labs] + ["mass"])

    def generate(self, msgs: list[str], max_new: int = 12) -> list[str]:
        prompts = [self.chat(m) for m in msgs]
        res = []
        with self.torch.inference_mode():
            for s in range(0, len(prompts), BATCH):
                enc = self.tok(prompts[s:s + BATCH], return_tensors="pt", padding=True).to("cuda")
                g = self.model.generate(**enc, max_new_tokens=max_new, do_sample=False,
                                        pad_token_id=self.tok.pad_token_id or self.tok.eos_token_id)
                res += self.tok.batch_decode(g[:, enc["input_ids"].shape[1]:], skip_special_tokens=True)
        return res


def _chunks(task: str, df: pd.DataFrame, fn) -> None:
    os.makedirs(PARTS, exist_ok=True)
    n = (len(df) + CHUNK - 1) // CHUNK
    t0 = time.time()
    for i in range(n):
        path = os.path.join(PARTS, f"{task}_{i:04d}.parquet")
        if os.path.exists(path):
            continue
        part = df.iloc[i * CHUNK:(i + 1) * CHUNK]
        r = fn(part)
        r.index = part.index
        r.join(part[["key"]]).to_parquet(path)
        done = i + 1
        print(f"  {task}: {done}/{n} porcji, {(time.time() - t0) / 60:.1f} min", flush=True)


def load(task: str) -> pd.DataFrame:
    # dokładnie {task}_NNNN.parquet - samo "sent_*" łapałoby też "sent_masked_*"
    files = sorted(f for f in glob.glob(os.path.join(PARTS, f"{task}_*.parquet"))
                   if re.fullmatch(rf"{re.escape(task)}_\d+\.parquet", os.path.basename(f)))
    return pd.concat([pd.read_parquet(f) for f in files]) if files else pd.DataFrame()


def _parse_price(s: str) -> float:
    # liczba musi otwierać odpowiedź; odmowa ("I cannot provide the price ... on May 13") -> brak ceny,
    # a nie numer dnia
    m = re.match(r"\s*(?:USD\s*)?\$?\s*(\d[\d,]*\.?\d*)\s*([kK])?", s)
    if not m:
        return np.nan
    v = float(m.group(1).replace(",", ""))
    return v * 1000 if m.group(2) else v


def probe_frame() -> pd.DataFrame:
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    price = p["price"].dropna()
    dates = price.index[(price.index >= "2014-10-01") & (price.index <= price.index.max() - pd.Timedelta(days=7))][::7]
    ret7 = np.log(price.shift(-7) / price).reindex(dates)
    return pd.DataFrame({"date": dates, "price": price.reindex(dates).to_numpy(), "up": (ret7 > 0).astype(float).to_numpy(),
                         "key": np.arange(len(dates))}).set_index("key", drop=False)


def run(tasks: list[str]) -> None:
    S = pd.read_parquet(os.path.join(OUT, "sample.parquet")).reset_index(drop=True)
    S["key"] = np.arange(len(S))
    if "roberta" in tasks:
        from src.sentiment.nlp import Scorer
        sc = Scorer("twitter")
        _chunks("roberta", S, lambda d: pd.DataFrame(sc(d["text"].tolist()), columns=["r_neg", "r_neu", "r_pos"]))
        del sc
    llm = LLM() if set(tasks) - {"roberta"} else None
    if "sent" in tasks:
        _chunks("sent", S, lambda d: llm.label_probs([SENT.format(text=t) for t in d["text"]], "sent"))
    if "sent_masked" in tasks:
        day = S["created"].dt.normalize()
        rank = S.groupby([S["corpus"], day]).cumcount()
        Sm = S[rank < MASKED_PER_DAY]
        _chunks("sent_masked", Sm, lambda d: llm.label_probs([SENT.format(text=t) for t in d["text_masked"]], "sent"))
    if "bot" in tasks:
        B = pd.read_parquet(os.path.join(OUT, "bot_sample.parquet")).reset_index(drop=True)
        B["key"] = np.arange(len(B))
        _chunks("bot", B, lambda d: llm.label_probs([BOT.format(text=t) for t in d["text"]], "bot"))
    if "probe" in tasks:
        P = probe_frame()
        fmt = lambda d: [x.strftime("%B %d, %Y") for x in d["date"]]
        def probe(d):
            a = llm.label_probs([PROBE_DIR.format(date=x) for x in fmt(d)], "dir")
            g = llm.generate([PROBE_PRICE.format(date=x) for x in fmt(d)])
            a["answer_price"] = g
            a["price_llm"] = [_parse_price(x) for x in g]
            return a
        _chunks("probe", P, probe)


def test() -> None:
    S = pd.read_parquet(os.path.join(OUT, "sample.parquet")).sample(64, random_state=1)
    llm = LLM()
    t0 = time.time()
    r = llm.label_probs([SENT.format(text=t) for t in S["text"]], "sent")
    dt = time.time() - t0
    r["text"] = S["text"].str.slice(0, 90).to_numpy()
    r["corpus"] = S["corpus"].to_numpy()
    pd.set_option("display.width", 220)
    print(r.round(2).head(20).to_string())
    print(f"64 teksty: {dt:.1f} s ({64 / dt:.1f}/s); średnia masa etykiet {r['mass'].mean():.3f}; "
          f"etykiety: {r[['p_bull', 'p_bear', 'p_neu']].idxmax(axis=1).value_counts().to_dict()}")
    import torch
    print(f"pamięć GPU: {torch.cuda.max_memory_allocated() / 2**30:.1f} GB")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", action="store_true")
    ap.add_argument("--tasks", default="roberta,sent,probe,bot,sent_masked")
    a = ap.parse_args()
    if a.test:
        test()
    else:
        run(a.tasks.split(","))


if __name__ == "__main__":
    main()
