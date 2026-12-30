"""Ile obliczeń kosztuje każdy model, a ile daje (pomysł VI-42).

Koszt = uczenie co miesiąc i prognozy na cały okres testowy:
  - modele na procesorze: czas procesora zmierzony tu na jednym wątku dla trzech miesięcy (pierwszy, środkowy, ostatni) i przeliczony na wszystkie;
  - modele na karcie (RTX A3000 12 GB): czas zegarowy zapisany w prawdziwych przebiegach (GPU niżej, ze źródłem). Nic nie jest szacowane "na oko".
Czas na karcie i na procesorze to różne jednostki sprzętu, więc porównujemy rzędy wielkości. Strojenie ustawień (siatka XGBoost, wybór epok i siatka
dostrajania) nie jest wliczone poza LSTM, więc koszt modeli złożonych jest raczej zaniżony.
Teksty (TEXT niżej): te same 305 068 wpisów oceniły Twitter-RoBERTa i Qwen3-4B; czasy z data/processed/llm/classify.log.
Zysk (bez nowych testów hipotez, te same prognozy co w notebookach 04, 05 i 15):
  - zmienność: QLIKE względem HAR, test 2025-2026, uczenie co miesiąc, te same dni dla wszystkich modeli;
  - ryzyko: łączna strata FZ0 (VaR i ES 1%, 2,5%, 5%) po ETF-ach względem HAR + rynek.

Uruchomienie z katalogu głównego repo:
    python -m src.summary.compute_cost [--measure] [--jobs 4]     (pomiar ok. 1 min; bez --measure bierze zapisane czasy)
Wynik: data/processed/summary/compute_time.json (czasy), compute_cost.csv (czas i zysk)
"""
from __future__ import annotations

import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd

OUT = os.path.join("data", "processed", "summary")
GPU = {   # sekundy na karcie: (zadanie, model): (czas, skąd)
    ("zmienność", "LSTM: HAR + rynek"): (105, "210 s na oba warianty LSTM z wyborem liczby epok, po połowie"),
    ("zmienność", "LSTM: wszystko"): (105, "210 s na oba warianty LSTM z wyborem liczby epok, po połowie"),
    ("zmienność", "Chronos-2: sama zmienność"): (7, "1078 prognoz"),
    ("zmienność", "Chronos-2: + rynek i warstwy"): (56, "1078 prognoz"),
    ("zmienność", "TimesFM 3.0: sama zmienność"): (97, "1085 prognoz"),
    ("zmienność", "TimesFM 3.0: + rynek i warstwy"): (244, "1085 prognoz"),
    ("zmienność", "Chronos-2 dostrojony: sama zmienność"): (3671, "finetune_final.log: 22 miesiące = 3365 s, przeliczone na 24"),
    ("zmienność", "Chronos-2 dostrojony: + rynek i warstwy"): (1648, "finetune_final.log: 24 miesiące"),
    ("ryzyko", "Chronos-2: rynek"): (347, "2730 prognoz"), ("ryzyko", "Chronos-2: nastroje"): (447, "2730 prognoz"),
    ("ryzyko", "TimesFM 3.0: rynek"): (938, "2730 prognoz"), ("ryzyko", "TimesFM 3.0: nastroje"): (1170, "2730 prognoz"),
}

TEXT = {"n": 305_068, "Twitter-RoBERTa": 4.3 * 60, "Qwen3-4B": 402.8 * 60}


def _one_thread():
    from src.forecast.models import XGB
    if not getattr(XGB, "_one", False):
        base = XGB._model
        XGB._model = lambda self, **kw: base(self, **{**kw, "n_jobs": 1})
        XGB._one = True


def _time(task: str, name: str) -> dict:
    """Średni czas procesora jednego miesiąca (uczenie + prognozy). Pierwsze wywołanie to rozgrzewka (importy) i się nie liczy."""
    warnings.filterwarnings("ignore")
    _one_thread()
    import src.forecast.run as F
    import src.risk.var_es as V
    from src.divergence.index import build_index
    from src.forecast.features import build
    for mod, attr in ((F, "GARCH_SPECS"), (F, "specs"), (V, "_vol_specs")):       # proces roboczy bywa używany ponownie: zawsze zaczynaj od oryginału
        if not hasattr(mod, "_full_" + attr):
            setattr(mod, "_full_" + attr, getattr(mod, attr))
    X, groups, T = build()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    p = panel.set_index("date")
    z = build_index(panel).set_index("date")[["div_rozrzut"]]
    start = F.TEST_START if task == "zmienność" else V.OOS_START
    refits = list(pd.date_range(start, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]
    if name in F._full_GARCH_SPECS:
        r = (100 * p["log_return"]).loc["2018-02-01":] if task == "zmienność" else (100 * p["log_return"]).loc[X.index.min():]
        zz, v = z.reindex(r.index).ffill(), ((100 * p["rv"]) ** 2).reindex(r.index)
        F.GARCH_SPECS = V.GARCH_SPECS = {name: F._full_GARCH_SPECS[name]}
        step = (lambda R, Rn: F._garch_fit_predict(r, zz, v, R, Rn, "B")) if task == "zmienność" else (lambda R, Rn: V._garch_step(r, zz, R, Rn))
    elif task == "zmienność":
        params, full = json.load(open(os.path.join(F.OUT, "xgb_params.json"))), F._full_specs
        F.specs = lambda g, xp=None, h=None: {name: full(g, xp, h)[name]}
        step = lambda R, Rn: F._b_step(X, T, groups, params, R, Rn)
    else:
        r = (100 * p["log_return"]).loc[X.index.min():]
        rn, full = r.shift(-1).reindex(X.index), V._full__vol_specs(groups)
        src = next((k for k, t in V.TAIL_MODELS.items() if t == name), name)
        V._vol_specs = lambda g: {src: full[src]}
        step = lambda R, Rn: V._vol_step(X, groups, T["y1"], rn, R, Rn)
    pick = [0, len(refits) // 2, len(refits) - 1]
    if name not in ("MS(2)-GARCH-t", "MS(2)-GARCH-t + rozrzut (TVTP)"):
        step(refits[0], ends[0])
    s = []
    for i in pick:
        t = time.process_time()
        step(refits[i], ends[i])
        s.append(time.process_time() - t)
    return {"zadanie": task, "model": name, "s_miesiac": s, "miesiace": len(refits), "sekundy": float(np.mean(s) * len(refits))}


def measure(jobs: int) -> None:
    from joblib import Parallel, delayed
    import src.forecast.run as F
    vol = ["HAR", "HAR + rynek", "HAR + rynek + warstwy", "Elastic Net: wszystko", "XGBoost: wszystko", *F.GARCH_SPECS]
    risk = ["HAR", "HAR + rynek", "HAR + rynek + warstwy, ogon zależny od niezgody", "Elastic Net: wszystko", "XGBoost: wszystko", *F.GARCH_SPECS]
    todo = [("ryzyko", m) for m in risk[::-1]] + [("zmienność", m) for m in vol[::-1]]
    rows = Parallel(n_jobs=jobs, batch_size=1)(delayed(_time)(*t) for t in todo)
    os.makedirs(OUT, exist_ok=True)
    json.dump({"policzono": pd.Timestamp.now().isoformat(timespec="minutes"), "czasy": rows}, open(os.path.join(OUT, "compute_time.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


def gains() -> pd.DataFrame:
    from src.forecast.run import OUT as FO
    from src.regimes.evaluation import qlike
    P = pd.concat([pd.read_parquet(os.path.join(FO, f)) for f in ("preds.parquet", "preds_deep.parquet")], ignore_index=True)
    P = P[P["scheme"].astype(str) == "B"].copy()
    P["q"] = qlike(np.exp(P["y"]), P["pred_var"])
    out = {}
    for h in (1, 7, 30):
        q = P[P["h"] == h].pivot(index="date", columns="model", values="q").dropna()
        out[f"zysk_h{h}"] = -100 * (q.mean() / q["HAR"].mean() - 1)
        out[f"dni_h{h}"] = pd.Series(len(q), index=q.columns)
    vol = pd.DataFrame(out).rename_axis("model").reset_index().assign(zadanie="zmienność")
    from src.risk.long_eval import REF
    from src.risk.var_es import LEVELS
    from src.regimes.evaluation import fz0_loss
    V = pd.read_parquet("data/processed/risk/var_es.parquet").query("date >= '2024-01-11'")
    L = []
    for a in LEVELS:                                                               # łączna strata jak w src.risk.long_eval
        x = V.assign(f=fz0_loss(V["r"], V[f"VaR{a:g}"], V[f"ES{a:g}"], a)).pivot(index="date", columns="model", values="f").dropna()
        L.append(x / x[REF].mean())
    f = sum(L) / len(LEVELS)
    risk = (-100 * (f.mean() / f[REF].mean() - 1)).rename("zysk_h1").rename_axis("model").reset_index().assign(zadanie="ryzyko", dni_h1=len(f))
    fv = json.load(open("data/processed/risk/foundation_var.json", encoding="utf-8"))["tests"]
    extra = pd.DataFrame([{"model": t["model"], "zysk_h1": -t["zmiana_pct"], "dni_h1": t["n"], "zadanie": "ryzyko"} for t in fv
                          if t["okres"] == "po ETF" and t["odniesienie"] == REF and not t["model"].startswith("Śr")])
    return pd.concat([vol, risk, extra[~extra["model"].isin(risk["model"])]], ignore_index=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--measure", action="store_true")
    ap.add_argument("--jobs", type=int, default=4)
    a = ap.parse_args()
    if a.measure:
        measure(a.jobs)
    t = pd.DataFrame(json.load(open(os.path.join(OUT, "compute_time.json"), encoding="utf-8"))["czasy"])[["zadanie", "model", "sekundy"]].assign(sprzet="procesor", zrodlo="pomiar")
    g = pd.DataFrame([{"zadanie": k[0], "model": k[1], "sekundy": v[0], "sprzet": "karta", "zrodlo": v[1]} for k, v in GPU.items()])
    d = pd.concat([t, g], ignore_index=True).merge(gains(), on=["zadanie", "model"], how="left")
    assert d["zysk_h1"].notna().all(), d[d["zysk_h1"].isna()]
    d.sort_values(["zadanie", "sekundy"]).to_csv(os.path.join(OUT, "compute_cost.csv"), index=False, encoding="utf-8")
    print(d.sort_values(["zadanie", "sekundy"]).drop(columns="zrodlo").round(2).to_string(index=False))


if __name__ == "__main__":
    main()
