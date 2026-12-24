"""Test przecieku na modelach chronologicznie spójnych (ChronoBERT: He, Lv, Manela i Wu, 2025; licencja MIT).

Każdy rocznik modelu widział tylko teksty do końca swojego roku. Jeżeli rocznik 2024 "przewiduje" rok 2021 lepiej niż rocznik
2020, różnica to wiedza o przyszłości, a nie treść wiadomości. To czystszy test niż maskowanie dat (src.llm).

A. Prognoza. Nagłówki Crypto News (cryptovision, 2018-2024). Dla roku testu Y = 2020..2024: średni wektor nagłówków z dnia t
   (rocznik Y-1 = "uczciwy", rocznik 2024 = "z przyszłości"), regresja grzbietowa uczona na latach Y-2 i Y-1, prognoza
   zwrotu BTC w dniu t+1. Kara wybierana na ostatnich 20% próby uczącej, osobno dla każdego rocznika.
B. Pamięć. Zdania z luką, np. "In 2022, the price of Bitcoin [MASK].": przewaga słów wzrostu nad słowami spadku w lukach dla
   lat 2017-2024, roczniki sprzed i po danym roku.

USTALONE PRZED URUCHOMIENIEM (24.12.2026): test główny - różnica korelacji prognozy ze zwrotem t+1 (rocznik 2024 minus uczciwy),
lata 2020-2023 razem, bootstrap blokowy 10 dni, jednostronnie, p < 0,05 = przeciek. Rok 2024 osobno (rocznik 2024 widział go
w całości, uczciwy 2023). Pomocniczo zwrot z dnia t (czy wektory w ogóle niosą treść) i log RV w dniu t+1. Część B opisowo.
W 2020 r. uczenie obejmuje 2018-2019.

Potrzebuje karty graficznej (ok. 10 min) i pobiera 6 modeli po ok. 600 MB (cache Hugging Face).
Uruchomienie z katalogu głównego repo:
    python -m src.llm.chronobert              # całość; wektory w cache, przerwane liczenie jest wznawiane
    python -m src.llm.chronobert --fake       # próba na losowych wektorach, bez karty i pobierania
Wynik: data/processed/llm/chronobert.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import time

import numpy as np
import pandas as pd

VINTAGE = "manelalab/chrono-bert-v1-{}1231"
FUTURE, YEARS = 2024, (2020, 2021, 2022, 2023, 2024)
CACHE = os.path.join("data", "processed", "llm", "chronobert_vectors")
OUT = os.path.join("data", "processed", "llm", "chronobert.json")
BATCH, MAX_LEN, MIN_NEWS = 256, 96, 3
UP, DOWN = ["rose", "increased", "surged", "soared", "doubled"], ["fell", "dropped", "declined", "crashed", "collapsed"]
TEMPLATES = ["In {y}, the price of Bitcoin [MASK].", "During {y}, the price of Bitcoin [MASK] sharply.", "By the end of {y}, Bitcoin had [MASK] over the year."]


def news() -> pd.DataFrame:
    d = pd.concat([pd.read_parquet(f, columns=["created", "title", "description"]) for f in glob.glob("data/raw/text/cryptovision/*.parquet")])
    d["date"] = pd.to_datetime(d["created"], utc=True).dt.tz_localize(None).dt.normalize()
    d["text"] = d["title"].fillna("") + ". " + d["description"].fillna("")
    d = d[d["date"].between("2018-01-01", "2024-12-31") & (d["text"].str.len() > 15)].drop_duplicates(["date", "text"])
    return d.sort_values(["date", "text"])[["date", "text"]].reset_index(drop=True)


def daily_vectors(vintage: int, years: list[int], N: pd.DataFrame, fake: bool) -> pd.DataFrame:
    """Średni wektor nagłówków z każdego dnia; osobny plik na rocznik i rok tekstów."""
    parts, model = [], None
    for y in years:
        path = os.path.join(CACHE, f"v{vintage}_t{y}.parquet")
        n = N[N["date"].dt.year == y]
        if fake:
            days = n["date"].unique()
            parts.append(pd.DataFrame(np.random.default_rng(vintage * 10000 + y).standard_normal((len(days), 32)), index=pd.DatetimeIndex(days)))
            continue
        if not os.path.exists(path):
            import torch
            from transformers import AutoModel, AutoTokenizer
            if model is None:
                name = VINTAGE.format(vintage)
                tok = AutoTokenizer.from_pretrained(name)
                model = AutoModel.from_pretrained(name, dtype=torch.float16, attn_implementation="sdpa").to("cuda").eval()
            order = np.argsort(n["text"].str.len().to_numpy(), kind="stable")
            texts, vec, t0 = n["text"].to_numpy(), np.empty((len(n), 768), np.float32), time.time()
            with torch.inference_mode():
                for i in range(0, len(n), BATCH):
                    ix = order[i:i + BATCH]
                    b = tok(list(texts[ix]), padding=True, truncation=True, max_length=MAX_LEN, return_tensors="pt").to("cuda")
                    b.pop("token_type_ids", None)
                    h, m = model(**b).last_hidden_state.float(), b["attention_mask"][..., None]
                    vec[ix] = ((h * m).sum(1) / m.sum(1)).cpu().numpy()
            g = pd.DataFrame(vec).groupby(n["date"].to_numpy())
            v = g.mean()[g.size() >= MIN_NEWS]
            v.columns = v.columns.astype(str)
            os.makedirs(CACHE, exist_ok=True)
            v.to_parquet(path)
            print(f"  rocznik {vintage}, teksty {y}: {len(n)} nagłówków, {time.time() - t0:.0f} s", flush=True)
        parts.append(pd.read_parquet(path))
    if model is not None:
        import torch
        del model
        torch.cuda.empty_cache()
    return pd.concat(parts)


def ridge(Xtr, ytr, Xte) -> np.ndarray:
    mu, sd = Xtr.mean(0), Xtr.std(0) + 1e-9
    A, C = (Xtr - mu) / sd, (Xte - mu) / sd
    fit = lambda X, y, l: X.T @ np.linalg.solve(X @ X.T + l * X.shape[1] * np.eye(len(X)), y - y.mean())
    k = int(.8 * len(A))
    grid = 10.0 ** np.arange(-2, 5)
    err = [np.mean((A[k:] @ fit(A[:k], ytr[:k], l) + ytr[:k].mean() - ytr[k:]) ** 2) for l in grid]
    return C @ fit(A, ytr, grid[int(np.argmin(err))]) + ytr.mean()


def forecasts(N, T, fake) -> pd.DataFrame:
    fut = daily_vectors(FUTURE, list(range(2018, 2025)), N, fake)
    out = []
    for Y in YEARS:
        real = daily_vectors(Y - 1, [Y - 2, Y - 1, Y], N, fake)
        for tag, V in (("uczciwy", real), ("z przyszłości", fut)):
            d = V.join(T, how="inner")
            for goal in T.columns:
                x = d.dropna(subset=[goal])
                tr, te = (x.index >= f"{Y - 2}-01-01") & (x.index < f"{Y - 1}-12-31"), x.index.year == Y       # cel t+1 z ostatniego dnia uczenia < 1.01.Y
                f = ridge(x.loc[tr, V.columns].to_numpy(float), x.loc[tr, goal].to_numpy(), x.loc[te, V.columns].to_numpy(float))
                out.append(pd.DataFrame({"date": x.index[te], "rok": Y, "model": tag, "cel": goal, "y": x.loc[te, goal].to_numpy(), "f": f}))
    return pd.concat(out, ignore_index=True)


def compare(P: pd.DataFrame, years, goal, B=5000, block=10) -> dict:
    p = P[(P["cel"] == goal) & P["rok"].isin(years)].pivot(index="date", columns="model", values=["y", "f"]).dropna()
    y = p[("y", "uczciwy")]
    std = lambda s: ((s - s.groupby(s.index.year).transform("mean")) / s.groupby(s.index.year).transform("std")).to_numpy()   # w obrębie roku
    a, b, z = std(p[("f", "uczciwy")]), std(p[("f", "z przyszłości")]), std(y)
    n, rng = len(z), np.random.default_rng(0)
    ix = ((rng.integers(0, n, (B, n // block + 1))[:, :, None] + np.arange(block)).reshape(B, -1)[:, :n]) % n
    ca, cb = (a * z).mean(), (b * z).mean()
    da, db = (a * z)[ix].mean(1), (b * z)[ix].mean(1)
    return {"cel": goal, "lata": f"{min(years)}-{max(years)}", "n": n, "kor_uczciwy": ca, "p_uczciwy": float((da <= 0).mean()), "kor_z_przyszlosci": cb,
            "p_z_przyszlosci": float((db <= 0).mean()), "roznica": cb - ca, "p_przeciek": float(((db - da) - (cb - ca) >= cb - ca).mean())}


def memory() -> list[dict]:
    import torch
    from transformers import AutoModelForMaskedLM, AutoTokenizer
    rows = []
    for v in sorted({Y - 1 for Y in YEARS} | {FUTURE}):
        name = VINTAGE.format(v)
        tok = AutoTokenizer.from_pretrained(name)
        m = AutoModelForMaskedLM.from_pretrained(name, dtype=torch.float16, attn_implementation="sdpa").to("cuda").eval()
        ids = lambda ws: [i[0] for w in ws if len(i := tok(" " + w, add_special_tokens=False)["input_ids"]) == 1]
        up, dn = ids(UP), ids(DOWN)
        for y in range(2017, 2025):
            s = []
            for t in TEMPLATES:
                b = tok(t.format(y=y).replace("[MASK]", tok.mask_token), return_tensors="pt").to("cuda")
                b.pop("token_type_ids", None)
                with torch.inference_mode():
                    lp = m(**b).logits.float()[0, (b["input_ids"][0] == tok.mask_token_id).nonzero()[0, 0]].log_softmax(-1)
                s.append(float(torch.logsumexp(lp[up], 0) - torch.logsumexp(lp[dn], 0)))
            rows.append({"rocznik": v, "rok": y, "przewaga_wzrostu": float(np.mean(s)), "slowa_wzrostu": len(up), "slowa_spadku": len(dn)})
        del m
        torch.cuda.empty_cache()
    return rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fake", action="store_true")
    a = ap.parse_args()
    t0 = time.time()
    N = news()
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    r, lv = 100 * p["log_return"], np.log(p["rv"])
    T = pd.DataFrame({"zwrot t+1": r.shift(-1), "zwrot t": r, "log RV t+1": lv.shift(-1)})
    print(f"Nagłówki: {len(N)}, dni: {N['date'].nunique()}", flush=True)
    P = forecasts(N, T, a.fake)
    R = [compare(P, ys, g) for g in T.columns for ys in ((2020, 2021, 2022, 2023), (2024,))]
    pd.set_option("display.width", 220)
    print(pd.DataFrame(R).round(3).to_string(index=False))
    if a.fake:
        return print(f"Próba bez karty: {time.time() - t0:.0f} s, nic nie zapisano")
    M = memory()
    yr = r.groupby(r.index.year).sum().loc[2017:2024]
    print(pd.DataFrame(M).pivot(index="rocznik", columns="rok", values="przewaga_wzrostu").round(2).to_string()); print("zwrot roczny (log %):", yr.round(0).to_dict())
    json.dump({"tests": R, "memory": M, "year_return": {int(k): float(v) for k, v in yr.items()}}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    print(f"Gotowe: {time.time() - t0:.0f} s -> {OUT}")


if __name__ == "__main__":
    main()
