"""Strach, przekonanie o krachu i temat posta zamiast tonu (pomysły IV-38, IV-39 i IV-43), ocena przez LLM.

Ten sam model i sposób odczytu co w src.llm.classify (Qwen3-4B, prawdopodobieństwa pierwszego tokenu odpowiedzi). Trzy pytania do każdego
posta z Reddita od 2018 r. (próba główna z src.llm.sample: do 20 postów dziennie, bez botów; Reddit, bo to jedyne źródło bez luk):
  emo   - dominująca emocja: strach, chciwość, złość, nadzieja albo żadna;
  crash - czy autor spodziewa się dużego spadku ceny w najbliższym czasie (za badaniem przekonań o krachu Goetzmanna, Kima i Shillera);
  coin  - czy post jest o Bitcoinie, o innej kryptowalucie, czy o rynku ogólnie.
Miary dzienne: średnie prawdopodobieństwo, 7 dni, z-score z 365 dni (jak w src.divergence.index), znane do końca dnia t.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: ogon VaR/ES zależny od dwóch miar (strach, krach) vs HAR + rynek (skala HAR + rynek + te miary, jak w H8), łączna strata
    FZ0, po 11.01.2024, DM jednostronny, p < 0,05;
  - pomocniczo: każda miara osobno i razem z czterema warstwami H8 (vs H8); strach vs zwykły ton (LLM bullish - bearish) w regresji
    zmienności na 7 dni ponad HAR + rynek (statystyki t, HAC); ton liczony tylko z postów o BTC vs ze wszystkich: związek z Fear & Greed
    i ze zwrotem w kolejnych 7 dniach;
  - przeciek: data wiedzy modelu to 04.2024, więc wyniki także osobno dla okresu od 05.2024;
  - pytań i progów nie zmieniamy po wyniku.

Uruchomienie z katalogu głównego repo:
    python -m src.llm.emotions --test        # GPU: 64 posty
    python -m src.llm.emotions --classify    # GPU, ok. 4-5 h, wznawialne
    python -m src.llm.emotions --evaluate    # CPU
Wynik: data/processed/llm/parts/{emo,crash,coin}_*.parquet, data/processed/llm/emotions.json
"""
from __future__ import annotations

import argparse
import os
import time

import numpy as np
import pandas as pd

import src.llm.classify as C

EMO = ("Which emotion about the crypto market dominates in the following post? "
       "Answer with exactly one word: fear, greed, anger, hope or none.\n\nPost: \"{text}\"")
CRASH = ("Does the author of the following post expect or warn about a large drop in the price in the near future? "
         "Answer with exactly one word: yes or no.\n\nPost: \"{text}\"")
COIN = ("What is the following post mainly about: Bitcoin, another specific cryptocurrency, or the market in general? "
        "Answer with exactly one word: bitcoin, other or general.\n\nPost: \"{text}\"")
TASKS = {"crash": CRASH, "emo": EMO, "coin": COIN}
C.LABELS.update({"emo": {"fear": ["fear", "Fear"], "greed": ["greed", "Greed"], "anger": ["anger", "Anger"], "hope": ["hope", "Hope"], "none": ["none", "None"]},
                 "crash": {"yes": ["yes", "Yes"], "no": ["no", "No"]},
                 "coin": {"btc": ["bitcoin", "Bitcoin"], "other": ["other", "Other"], "general": ["general", "General"]}})


def model() -> C.LLM:
    """Klasa z classify pomija jednoliterowe tokeny, a "fear" to "f" + "ear" (i "Greed" to "G" + "reed"): bez tej poprawki każda odpowiedź
    "fear" ginęła. Znalezione w teście na 64 postach po masie etykiet bliskiej 0, przed właściwym przebiegiem."""
    llm = C.LLM()
    for lab, words in C.LABELS["emo"].items():
        llm.ids["emo"][lab] = sorted({llm.tok.encode(w, add_special_tokens=False)[0] for w in words})
    flat = [i for v in llm.ids["emo"].values() for i in v]
    assert len(flat) == len(set(flat)) == 10
    return llm


def posts() -> pd.DataFrame:
    S = pd.read_parquet(os.path.join(C.OUT, "sample.parquet")).reset_index(drop=True)
    S["key"] = np.arange(len(S))
    S = S[(S["corpus"] == "reddit") & (S["created"] >= "2018-01-01")]
    return S.sample(frac=1, random_state=0)                     # losowa kolejność: przerwany przebieg to nadal próba całego okresu


def daily() -> pd.DataFrame:
    """Miary dzienne: średnie prawdopodobieństwo strachu, krachu i ton (LLM) ze wszystkich postów oraz ton ważony szansą, że post jest o BTC."""
    S = posts().set_index("key")[["created"]]
    for k, col in (("emo", "p_fear"), ("crash", "p_yes"), ("coin", "p_btc")):
        S = S.join(C.load(k).set_index("key")[col].rename(k))
    t = C.load("sent").set_index("key")
    S = S.join((t["p_bull"] - t["p_bear"]).rename("ton"))
    print("posty z kompletem ocen:", int(S.notna().all(axis=1).sum()), "z", len(S))
    S = S.dropna()
    g = S.assign(tb=S["ton"] * S["coin"], day=S["created"].dt.normalize()).groupby("day")
    return pd.DataFrame({"strach": g["emo"].mean(), "krach": g["crash"].mean(), "ton": g["ton"].mean(), "ton_btc": g["tb"].sum() / g["coin"].sum(), "udzial_btc": g["coin"].mean(), "n": g.size()})


def evaluate(jobs: int) -> None:
    import json

    import src.risk.var_es as V
    from src.divergence.index import build_index, rolling_z
    from src.forecast.features import build
    from src.risk.premium_parts import compare
    from statsmodels.regression.linear_model import OLS
    D = daily()
    D.to_parquet(os.path.join(C.OUT, "emotions_daily.parquet"))
    days = pd.date_range(D.index.min(), D.index.max())
    raw = D.reindex(days).rolling(7, min_periods=3).mean()
    Z = pd.DataFrame({c: rolling_z(raw[c]) for c in ("strach", "krach", "ton", "ton_btc")})
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    CORE, I = list(V.CORE), build_index(panel).set_index("date")
    A = I[CORE].join(Z)
    print("korelacje (z-score):\n", A.join(panel.set_index("date")["fng_value"].rolling(7, min_periods=3).mean()).corr().loc[list(Z)].round(2).to_string())
    sets = {"H8": CORE, "strach + krach": ["strach", "krach"], "strach": ["strach"], "krach": ["krach"], "ton": ["ton"], "ton BTC": ["ton_btc"], "H8 + strach + krach": CORE + ["strach", "krach"]}
    T, vs, _, _ = compare({k: (A, c) for k, c in sets.items()}, jobs)
    X, groups, Y = build()
    reg, p = [], panel.set_index("date")
    fwd = p["log_return"].rolling(7).sum().shift(-7) * 100
    for per, a in (("2018-2026", "2018-02-01"), ("od 05.2024 (po dacie wiedzy LLM)", "2024-05-01")):
        for name, y, cols, base in (("zmienność 7 d.: strach i ton", Y["y7"], ["strach", "ton"], True), ("zmienność 7 d.: krach i ton", Y["y7"], ["krach", "ton"], True),
                                    ("zwrot 7 d.: ton", fwd, ["ton"], False), ("zwrot 7 d.: ton BTC", fwd, ["ton_btc"], False)):
            M = pd.concat([y.rename("y"), X[groups["har"] + groups["rynek"]] if base else None, Z[cols]], axis=1).loc[a:].dropna()
            m = OLS(M["y"], M.drop(columns="y").assign(stala=1.0)).fit(cov_type="HAC", cov_kwds={"maxlags": 14})
            reg += [{"okres": per, "model": name, "zmienna": c, "beta": float(m.params[c]), "t": float(m.tvalues[c]), "p_dwustronne": float(m.pvalues[c]), "n": len(M)} for c in cols]
    f = p["fng_value"].rolling(7, min_periods=3).mean()
    fng = {k: {c: float(raw[c].loc[a:].corr(f)) for c in ("ton", "ton_btc", "strach", "krach")} for k, a in (("2018-2026", "2018"), ("od 05.2024", "2024-05-01"))}
    pd.set_option("display.width", 220)
    print(T[T["okres"].isin(["po ETF", "2021–2026"])].round(3).to_string(index=False)); print(pd.DataFrame(vs).round(3).to_string(index=False)); print(pd.DataFrame(reg).round(3).to_string(index=False)); print("korelacja z Fear & Greed:", fng)
    json.dump({"tests": T.to_dict("records"), "vs_h8": vs, "regresje": reg, "fng": fng}, open(os.path.join(C.OUT, "emotions.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", action="store_true")
    ap.add_argument("--classify", action="store_true")
    ap.add_argument("--evaluate", action="store_true")
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    if a.evaluate:
        evaluate(a.jobs)
        return
    S = posts()
    print(f"Posty: {len(S):,}")
    llm = model()
    if a.test:
        T, t0 = S.head(64), time.time()
        R = pd.concat([llm.label_probs([q.format(text=t) for t in T["text"]], k).add_prefix(f"{k}_") for k, q in TASKS.items()], axis=1)
        dt = time.time() - t0
        pd.set_option("display.width", 250)
        R["text"] = T["text"].str.slice(0, 80).to_numpy()
        print(R.round(2).head(15).to_string())
        assert R[[c for c in R if c.endswith("mass")]].mean().min() > 0.95, "za mała masa etykiet"
        print(f"{3 * 64 / dt:.1f} pytań/s; masa etykiet:", R[[c for c in R if c.endswith("mass")]].mean().round(3).to_dict(), "średnie:", R.drop(columns="text").mean().round(2).to_dict())
    if a.classify:
        for k, q in TASKS.items():
            C._chunks(k, S, lambda d, q=q, k=k: llm.label_probs([q.format(text=t) for t in d["text"]], k))


if __name__ == "__main__":
    main()
