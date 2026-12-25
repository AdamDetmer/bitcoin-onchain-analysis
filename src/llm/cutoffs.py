"""Przeciek przyszłości w LLM: cztery modele o różnych datach wiedzy (pomysł 21 z drugiej listy).

Notebook 11 pokazał, że Qwen3-4B zgadza się z Fear & Greed lepiej niż RoBERTa tylko przed swoją datą wiedzy. Jeden model nie pozwala odróżnić
przecieku od zmiany języka postów w tym samym czasie. Cztery modele z różnymi datami pozwalają: w tym samym miesiącu jeden model zna przyszłość,
a drugi nie. Różnice w różnicach (stałe efekty modelu i miesiąca) usuwają więc wszystko, co zmieniło się w danych miesiącu dla wszystkich modeli.

Modele i daty wiedzy: Phi-3.5-mini (10.2023), Phi-4-mini (06.2024) - z kart modeli; SmolLM3-3B (06.2025) - z szablonu rozmowy modelu;
Qwen3-4B (04.2024) - oszacowana wcześniej z testu cen (notebook 11). Twitter-RoBERTa (tweety do końca 2021 r.) nie zna żadnego z badanych miesięcy
i służy jako grupa kontrolna.
Teksty: Reddit, po 6 postów dziennie z próby src.llm.sample, 01.2022 - 12.2026; te same dla wszystkich modeli i ta sama instrukcja co w classify.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  test główny:  zgodność ~ efekt modelu + efekt miesiąca + b * (miesiąc po dacie wiedzy modelu); zgodność = korelacja Spearmana dziennego
                sentymentu z Fear & Greed w miesiącu (min. 20 dni); b < 0 (jednostronnie, bootstrap bloków 3 miesięcy, 5000 losowań), p < 0,05
                = model mierzy nastrój lepiej w czasie, który zna z treningu;
  kontrola metody: to samo dla błędu ceny podanej bez tekstu (|log błąd| w tygodniu, najwyżej 1; odmowa = 1) - tu b > 0 musi wyjść,
                inaczej daty wiedzy są źle przyjęte;
  pomocniczo:   zgodność ze zwrotem z następnego dnia, trafność kierunku bez tekstu, wyniki dla każdego modelu osobno.

    python -m src.llm.cutoffs --score      # GPU, ok. 15 min na model; wznawialne
    python -m src.llm.cutoffs              # ocena, CPU
Wynik: data/processed/llm/cutoffs/*.parquet, cutoffs.json
"""
from __future__ import annotations

import argparse
import json
import os
import time

import numpy as np
import pandas as pd

import src.llm.classify as C

DIR = os.path.join(C.OUT, "cutoffs")
MODELS = {"Phi-3.5-mini": ("microsoft/Phi-3.5-mini-instruct", "2023-10-31"), "Phi-4-mini": ("microsoft/Phi-4-mini-instruct", "2024-06-30"), "SmolLM3-3B": ("HuggingFaceTB/SmolLM3-3B", "2025-06-30")}
CUT = {k: pd.Timestamp(v[1]) for k, v in MODELS.items()} | {"Qwen3-4B": pd.Timestamp("2024-04-30"), "Twitter-RoBERTa": pd.Timestamp("2021-12-31")}
PER_DAY, START = 6, "2022-01-01"
slug = lambda m: m.lower().replace(".", "").replace("-", "_")


def sample() -> pd.DataFrame:
    S = pd.read_parquet(os.path.join(C.OUT, "sample.parquet")).reset_index(drop=True)
    S["key"] = np.arange(len(S))
    S = S[(S["corpus"] == "reddit") & (S["created"] >= START)]
    S["day"] = S["created"].dt.normalize()
    return S[S.groupby("day").cumcount() < PER_DAY]


class Model(C.LLM):
    """Jak C.LLM, ale dowolny model, bf16 i bez trybu "myślenia"."""
    def __init__(self, name: str):
        import torch
        from transformers import AutoModelForCausalLM, AutoTokenizer
        self.torch, self.tok = torch, AutoTokenizer.from_pretrained(name)
        self.tok.padding_side = "left"
        if self.tok.pad_token_id is None:
            self.tok.pad_token = self.tok.eos_token
        self.model = AutoModelForCausalLM.from_pretrained(name, dtype=torch.bfloat16, device_map="cuda", attn_implementation="sdpa").eval()
        first = lambda w: self.tok.encode(w, add_special_tokens=False)[0]
        self.ids = {t: {lab: sorted({first(w) for w in words if len(self.tok.decode([first(w)]).strip()) >= 2}) for lab, words in labs.items()} for t, labs in C.LABELS.items() if t != "bot"}
        for t, labs in self.ids.items():
            flat = [i for v in labs.values() for i in v]
            assert all(labs.values()) and len(flat) == len(set(flat)), (t, {k: [self.tok.decode([i]) for i in v] for k, v in labs.items()})

    def chat(self, user: str) -> str:
        return self.tok.apply_chat_template([{"role": "system", "content": C.SYSTEM}, {"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)


def ready(name: str) -> bool:
    """Czy wszystkie pliki wag są już w pamięci podręcznej (pobieranie może trwać w tle)."""
    from huggingface_hub import try_to_load_from_cache as f
    i = f(name, "model.safetensors.index.json")
    if not isinstance(i, str) or not isinstance(f(name, "tokenizer.json"), str):
        return False
    return all(isinstance(f(name, x), str) for x in set(json.load(open(i, encoding="utf-8"))["weight_map"].values()))


def score() -> None:
    os.makedirs(DIR, exist_ok=True)
    S, P = sample(), C.probe_frame()
    dates = [x.strftime("%B %d, %Y") for x in P["date"]]
    for m, (name, _) in MODELS.items():
        a, b = (os.path.join(DIR, f"{slug(m)}_{k}.parquet") for k in ("sent", "probe"))
        if os.path.exists(a) and os.path.exists(b):
            continue
        while not ready(name):
            time.sleep(20)
        t0, llm = time.time(), Model(name)
        r = llm.label_probs([C.PROBE_DIR.format(date=x) for x in dates], "dir")
        r["answer_price"] = llm.generate([C.PROBE_PRICE.format(date=x) for x in dates], max_new=16)
        r.assign(date=P["date"].to_numpy()).to_parquet(b)
        print(f"  {m}: test wiedzy {(time.time() - t0) / 60:.1f} min, masa {r['mass'].mean():.3f}, np. {r['answer_price'].iloc[[100, 400, 600]].tolist()}", flush=True)
        s = llm.label_probs([C.SENT.format(text=t) for t in S["text"]], "sent")
        s.assign(key=S["key"].to_numpy()).to_parquet(a)
        print(f"  {m}: {len(S)} postów, razem {(time.time() - t0) / 60:.1f} min, masa {s['mass'].mean():.3f}", flush=True)
        del llm
        import gc, torch
        gc.collect(); torch.cuda.empty_cache()


def did(W: pd.DataFrame, block: int, side: int, B: int = 5000) -> dict:
    """W: wiersze = okresy, kolumny = modele. Różnice w różnicach z blokowym bootstrapem okresów."""
    post = pd.DataFrame({m: (W.index > CUT[m]).astype(float) for m in W}, index=W.index)

    def fit(Y, D):
        ok = np.isfinite(Y)
        w = ok.astype(float)
        def res(x):                                                              # usunięcie efektów modelu i okresu (iteracyjnie, bo są braki)
            x = np.where(ok, x, 0.0)
            for _ in range(60):
                x = (x - (x.sum(0) / np.maximum(w.sum(0), 1)) * 1) * w
                x = (x - (x.sum(1) / np.maximum(w.sum(1), 1))[:, None]) * w
            return x
        y, d = res(Y), res(D)
        return float((y * d).sum() / (d * d).sum())
    Y, D = W.to_numpy(float), post.to_numpy()
    b, rng, n = fit(Y, D), np.random.default_rng(0), len(W)
    bs = []
    for _ in range(B):
        i = ((rng.integers(0, n, n // block + 1)[:, None] + np.arange(block)) % n).ravel()[:n]
        if D[i].std(0).max() > 0:
            bs.append(fit(Y[i], D[i]))
    bs = np.array(bs)
    p = float(((bs >= 0) if side < 0 else (bs <= 0)).mean())
    return {"b": b, "ci95": [float(q) for q in np.quantile(bs, [.025, .975])], "p_jednostronne": max(p, 1 / len(bs)), "okresy": n, "modele": W.shape[1]}


def main() -> None:
    S = sample().set_index("key")
    q, r = C.load("sent").set_index("key"), C.load("roberta").set_index("key")
    X = pd.DataFrame({"Qwen3-4B": q["p_bull"] - q["p_bear"], "Twitter-RoBERTa": r["r_pos"] - r["r_neg"]}).reindex(S.index)
    probes = {"Qwen3-4B": pd.read_parquet(os.path.join(C.OUT, "res_probe.parquet")).set_index("date")}
    for m in MODELS:
        s = pd.read_parquet(os.path.join(DIR, f"{slug(m)}_sent.parquet")).set_index("key")
        X[m] = s["p_bull"] - s["p_bear"]
        probes[m] = pd.read_parquet(os.path.join(DIR, f"{slug(m)}_probe.parquet")).set_index("date")
    order = sorted(CUT, key=CUT.get)
    X = X[order]
    from src.llm.analysis import market
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")
    D, T = X.groupby(S["day"]).mean(), pd.DataFrame({"fng": p["fng_value"], "jutro": market()["ret_t1"]})
    mon = lambda col: pd.DataFrame({m: D.index.to_series().groupby(D.index.to_period("M")).apply(lambda g: D.loc[g.index, m].corr(T[col].reindex(g.index), method="spearman") if D.loc[g.index, m].notna().sum() >= 20 else np.nan) for m in order})
    A, R1 = mon("fng"), mon("jutro")
    for w in (A, R1):
        w.index = w.index.to_timestamp(how="end").normalize()
    P = C.probe_frame().set_index("date")
    E, K = {}, {}
    for m in order[1:]:
        z = probes[m]
        est = pd.Series([C._parse_price(str(x).strip()) for x in z["answer_price"]], index=z.index)
        E[m] = np.log(est / P["price"]).abs().clip(upper=1).fillna(1.0)
        K[m] = ((z["p_up"] > z["p_up"].rolling(53, center=True, min_periods=20).median()).astype(float) == P["up"]).astype(float)   # kierunek względem typowej odpowiedzi modelu w tym roku
    E, K = pd.DataFrame(E).loc["2022":], pd.DataFrame(K).loc["2022":]
    rows = [{"miara": "zgodność z Fear & Greed", "test": "główny", **did(A, 3, -1)}, {"miara": "błąd ceny bez tekstu", "test": "kontrola metody", **did(E, 13, 1)},
            {"miara": "zgodność ze zwrotem jutro", "test": "", **did(R1, 3, -1)}, {"miara": "trafność kierunku bez tekstu", "test": "", **did(K, 13, -1)}]
    per = pd.DataFrame([{"model": m, "data_wiedzy": f"{CUT[m]:%Y-%m}", "zgodnosc_przed": A.loc[A.index <= CUT[m], m].mean(), "zgodnosc_po": A.loc[A.index > CUT[m], m].mean(),
                         "roberta_przed": A.loc[A.index <= CUT[m], "Twitter-RoBERTa"].mean(), "roberta_po": A.loc[A.index > CUT[m], "Twitter-RoBERTa"].mean(),
                         "blad_ceny_rok_przed": E.loc[CUT[m] - pd.DateOffset(years=1):CUT[m], m].median() if m in E else np.nan, "blad_ceny_rok_po": E.loc[CUT[m]:CUT[m] + pd.DateOffset(years=1), m].median() if m in E else np.nan} for m in order])
    pd.set_option("display.width", 220)
    print(pd.DataFrame(rows).round(4).to_string()); print(per.round(3).to_string())
    print("korelacje wyników między modelami:\n", X.corr().round(2).to_string())
    print("błąd ceny, mediana w półroczach:\n", E.groupby([E.index.year, (E.index.month > 6) + 1]).median().round(2).to_string())
    json.dump({"tests": rows, "modele": per.to_dict("records"), "miesiace": {m: {f"{d:%Y-%m}": (None if pd.isna(v) else float(v)) for d, v in A[m].items()} for m in A}, "blad_ceny": {m: {f"{d:%Y-%m-%d}": float(v) for d, v in E[m].items()} for m in E},
               "posty": len(S)}, open(os.path.join(C.OUT, "cutoffs.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--score", action="store_true")
    score() if ap.parse_args().score else main()
