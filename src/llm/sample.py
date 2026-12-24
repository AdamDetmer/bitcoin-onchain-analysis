"""Próba tekstów do klasyfikacji modelem LLM (obowiązkowe rozszerzenie: LLM jako klasyfikator i test przecieku).

1. próba główna: z każdego korpusu maks. PER_DAY tekstów dziennie (losowo, stałe ziarno), po odfiltrowaniu
   botów (posty społecznościowe), z tym samym czyszczeniem i filtrem języka co główny potok (src.sentiment.nlp),
2. próba do sprawdzenia filtra botów: w każdym miesiącu maks. BOT_PER_MONTH postów z kont oznaczonych
   jako boty i tyle samo z pozostałych (tweety, Bluesky, Reddit),
3. wersja zamaskowana każdego tekstu (test przecieku): nazwy kryptowalut -> "the asset", liczby -> "N",
   nazwy miesięcy i lata usunięte - model nie może rozpoznać, o jaki moment i jakie ceny chodzi.

Uruchomienie z katalogu głównego repo:
    python -m src.llm.sample
Wynik: data/processed/llm/sample.parquet, data/processed/llm/bot_sample.parquet
"""
import glob
import os
import re

import numpy as np
import pandas as pd

from src.sentiment.nlp import CORPORA, _english, clean

OUT = os.path.join("data", "processed", "llm")
PER_DAY = 20
BOT_PER_MONTH = 15
SEED = 7
SOCIAL = ("tweets", "bluesky", "reddit")
USE = ("tweets", "bluesky", "reddit", "hackernews", "cryptovision")
AUTHOR = {"tweets": "user", "bluesky": "author", "reddit": "author", "hackernews": "author", "cryptovision": "source"}

_CRYPTO = re.compile(r"(?i)\b(bitcoins?|btc|xbt|satoshis?|sats|ethereum|ether|eth|crypto(currenc(y|ies))?|cryptos|"
                     r"altcoins?|blockchain|binance|coinbase|hodl\w*)\b|₿|\$btc|#\w+")
_MONTHS = re.compile(r"(?i)\b(jan(uary)?|feb(ruary)?|march|apr(il)?|june?|july?|aug(ust)?|sep(t(ember)?)?|"
                     r"oct(ober)?|nov(ember)?|dec(ember)?)\b|\b(may|mar)\b(?=\s*\d)|(?<=\d\s)(may|mar)\b")
_NUM = re.compile(r"\$?\d[\d,.]*[kKmMbB%]?")


def mask(text: str) -> str:
    t = _CRYPTO.sub("the asset", text)
    t = _MONTHS.sub("", t)
    t = _NUM.sub("N", t)
    return re.sub(r"\s+", " ", t).strip()


def months(corpus: str):
    pattern, make_text, lang = CORPORA[corpus]
    files = sorted(glob.glob(pattern))
    if len(files) == 1:
        d = pd.read_parquet(files[0])
        for _, g in d.groupby(d["created"].dt.to_period("M")):
            yield g, make_text, lang
        return
    by_month: dict[str, list[str]] = {}
    for f in files:                       # reddit: kilka subredditów na miesiąc w osobnych plikach
        key = re.search(r"(\d{4}-\d{2})", os.path.basename(f))
        by_month.setdefault(key.group(1) if key else f, []).append(f)
    for _, fs in sorted(by_month.items()):
        d = pd.concat([pd.read_parquet(f) for f in fs], ignore_index=True)
        for _, g in d.groupby(d["created"].dt.to_period("M")):
            yield g, make_text, lang


def build() -> None:
    os.makedirs(OUT, exist_ok=True)
    rng = np.random.default_rng(SEED)
    main, bots = [], []
    for corpus in USE:
        n0 = sum(len(x) for x in main)
        for d, make_text, lang in months(corpus):
            d = d.reset_index(drop=True)
            d["text"] = clean(make_text(d))
            d = d[d["text"].str.len() >= 15]
            if d.empty:
                continue
            d = d[_english(d, d["text"], lang).to_numpy()]
            if d.empty:
                continue
            if corpus in SOCIAL:
                from src.text.bots import bot_mask
                is_bot = bot_mask(d, corpus).to_numpy()
            else:
                is_bot = np.zeros(len(d), dtype=bool)
            d = d.assign(is_bot=is_bot, corpus=corpus, author=d[AUTHOR[corpus]].astype(str))
            cols = ["created", "corpus", "author", "text", "is_bot"]
            if corpus in SOCIAL:
                for flag in (True, False):
                    g = d[d["is_bot"] == flag]
                    if len(g):
                        bots.append(g.sample(n=min(len(g), BOT_PER_MONTH), random_state=int(rng.integers(1e9)))[cols])
            h = d[~d["is_bot"]]
            if h.empty:
                continue
            day = h["created"].dt.normalize()
            s = h.groupby(day, group_keys=False).apply(
                lambda g: g.sample(n=min(len(g), PER_DAY), random_state=int(rng.integers(1e9))))
            main.append(s[cols])
        print(f"  {corpus}: {sum(len(x) for x in main) - n0:,} tekstów w próbie głównej", flush=True)
    M = pd.concat(main, ignore_index=True)
    M["text"] = M["text"].str.slice(0, 600)
    M["text_masked"] = M["text"].map(mask)
    M.to_parquet(os.path.join(OUT, "sample.parquet"), index=False)
    B = pd.concat(bots, ignore_index=True)
    B["text"] = B["text"].str.slice(0, 600)
    B.to_parquet(os.path.join(OUT, "bot_sample.parquet"), index=False)
    print(f"Próba główna: {len(M):,}; próba botów: {len(B):,} ({B['is_bot'].sum():,} oznaczonych)")


if __name__ == "__main__":
    build()
