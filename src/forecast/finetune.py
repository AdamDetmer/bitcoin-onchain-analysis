"""Dostrojenie modelu typu foundation (Chronos-2) do zmienności BTC - rozszerzenie turnieju modeli (H8).

Chronos-2 (Amazon) jest wstępnie wytrenowany na tysiącach szeregów czasowych; w notebooku 04 używamy go
bez uczenia (zero-shot). Tu dostrajamy jego wagi na historii log wariancji BTC:
    cel        = dzienna log wariancja zrealizowana (z danych 5-minutowych), prognoza na 30 dni naprzód,
    kowarianty = dzień tygodnia (sobota, niedziela) jako zmienne znane z góry, a w wariancie
                 "+ rynek i warstwy" także przeszłe wartości zmiennych rynku i warstw (jak w zero-shot).
Funkcja straty Chronos-2: strata kwantylowa po 21 kwantylach prognozy.

Procedura (bez zaglądania w okres testowy 2025-2026):
    1. wybór ustawień: dostrojenie na danych do 31.12.2023 dla siatki {pełne dostrajanie, LoRA} x liczba
       kroków; ocena na prognozach z każdego dnia 2024 r. średnim QLIKE dla horyzontów 1, 7, 30 dni
       (tą samą miarą co cały turniej); punktem odniesienia jest zero-shot z tymi samymi wejściami,
    2. scenariusz A: najlepsze ustawienia, dostrojenie raz na danych do 31.12.2024, prognozy 2025-2026,
    3. scenariusz B: co miesiąc dostrojenie od nowa (z modelu bazowego, tymi samymi ustawieniami co A)
       na wszystkich danych sprzed miesiąca prognozy; pierwszy miesiąc = model A.
Wyniki zapisywane po każdym kroku do ft_parts/ (przerwany przebieg wznawia się od miejsca przerwania).
Przejście z log wariancji na wariancję jak w zero-shot: przesunięcie i skala z prognoz z ostatniego roku
przed okresem prognozy.

Uruchomienie z katalogu głównego repo (GPU):
    python -m src.forecast.finetune --select           # siatka ustawień -> finetune_selection.csv
    python -m src.forecast.finetune --final [--no-b]   # scenariusze A i B -> preds_deep.parquet
"""
import argparse
import json
import logging
import os
import shutil
import tempfile
import time
import warnings

import numpy as np
import pandas as pd
import torch

from src.forecast.deep import CHRONOS_MODEL, CONTEXT, COV, DEV
from src.forecast.features import HORIZONS, build
from src.forecast.run import OUT, TEST_START, TRAIN_END, VAL_START
from src.regimes.evaluation import qlike

warnings.filterwarnings("ignore")
logging.getLogger("transformers").setLevel(logging.ERROR)
H = max(HORIZONS)
KNOWN = ["sob", "nd"]
SEL_PATH = os.path.join(OUT, "finetune_selection.csv")
BEST_PATH = os.path.join(OUT, "finetune_best.json")
VARIANTS = {"sama zmienność": False, "+ rynek i warstwy": True}
GRID = [("lora", 1e-4, 100), ("lora", 1e-4, 300), ("lora", 1e-4, 1000),
        ("full", 1e-5, 100), ("full", 1e-5, 300), ("full", 1e-5, 1000)]
BATCH = 64


def load_series():
    X, _, T = build()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    lv = np.log((100 * panel["rv"]) ** 2).loc["2017-08-18":].interpolate(limit_direction="both")
    cov = X[COV].reindex(lv.index).ffill().fillna(0)
    days = pd.date_range(lv.index.min(), lv.index.max() + pd.Timedelta(days=H + 1))
    known = pd.DataFrame({"sob": days.dayofweek == 5, "nd": days.dayofweek == 6}, index=days).astype(np.float32)
    return lv, cov, known, T


def _f32(s) -> np.ndarray:
    return np.asarray(s, dtype=np.float32)


def train_input(lv, cov, known, end, use_cov) -> list:
    """Jeden szereg uczący do dnia `end` włącznie (okna losowane wewnątrz - nic spoza próby)."""
    t = lv.loc[:end]
    past = {k: _f32(known[k].reindex(t.index)) for k in KNOWN}
    if use_cov:
        past = {**{k: _f32(cov.loc[:end, k]) for k in COV}, **past}
    return [{"target": _f32(t), "past_covariates": past, "future_covariates": {k: None for k in KNOWN}}]


def predict_raw(pipe, lv, cov, known, dates, use_cov) -> pd.DataFrame:
    """Prognozy z dni `dates` (informacja do dnia d włącznie) -> log średniej wariancji na 1, 7, 30 dni."""
    inputs = []
    for d in dates:
        t = lv.loc[:d].iloc[-CONTEXT:]
        past = {k: _f32(known[k].reindex(t.index)) for k in KNOWN}
        if use_cov:
            c = cov.loc[:d].iloc[-CONTEXT:]
            past = {**{k: _f32(c[k]) for k in COV}, **past}
        fut = known.loc[d + pd.Timedelta(days=1):].iloc[:H]
        inputs.append({"target": _f32(t), "past_covariates": past, "future_covariates": {k: _f32(fut[k]) for k in KNOWN}})
    _, means = pipe.predict_quantiles(inputs, prediction_length=H, quantile_levels=[0.5], batch_size=64)
    paths = np.stack([m[0].float().cpu().numpy() for m in means])
    return pd.DataFrame({f"r{h}": np.log(np.exp(paths[:, :h]).mean(axis=1)) for h in HORIZONS}, index=pd.DatetimeIndex(dates))


def finetune(base, lv, cov, known, end, use_cov, mode, lr, steps, seed=0):
    if steps == 0:
        return base
    torch.manual_seed(seed)
    np.random.seed(seed)
    tmp = tempfile.mkdtemp(prefix="chronos_ft_")
    try:
        return base.fit(train_input(lv, cov, known, end, use_cov), prediction_length=H, finetune_mode=mode,
                        learning_rate=lr, num_steps=steps, batch_size=BATCH, context_length=CONTEXT,
                        output_dir=tmp, remove_printer_callback=True, disable_tqdm=True, seed=seed,
                        logging_strategy="no")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def calibrate(raw, T, cal_mask_fn):
    """Przesunięcie (log) i skala (wariancja) z dni wybranych przez cal_mask_fn(h)."""
    out = {}
    for h in HORIZONS:
        y = T[f"y{h}"].reindex(raw.index)
        m = cal_mask_fn(h) & y.notna().to_numpy()
        e = y[m] - raw[f"r{h}"][m]
        out[h] = (float(e.mean()), float(np.mean(np.exp(e))))
    return out


def val_score(raw, T) -> dict:
    """Średni QLIKE w 2024 r. (cel w całości przed końcem 2024), skala kalibrowana na tych samych dniach."""
    res = {}
    for h in HORIZONS:
        y = T[f"y{h}"].reindex(raw.index)
        m = (raw.index <= TRAIN_END - pd.Timedelta(days=h)) & y.notna().to_numpy()
        e = y[m] - raw[f"r{h}"][m]
        res[f"qlike_{h}"] = float(np.mean(qlike(np.exp(y[m]), np.exp(raw[f"r{h}"][m]) * np.mean(np.exp(e)))))
    res["qlike_sr"] = float(np.mean([res[f"qlike_{h}"] for h in HORIZONS]))
    return res


def select():
    from chronos import Chronos2Pipeline
    lv, cov, known, T = load_series()
    base = Chronos2Pipeline.from_pretrained(CHRONOS_MODEL, device_map=DEV)
    fit_end = VAL_START - pd.Timedelta(days=1)
    dates = [d for d in lv.index if VAL_START <= d <= TRAIN_END]
    rows = []
    for vname, use_cov in VARIANTS.items():
        for mode, lr, steps in [("zero-shot", 0.0, 0)] + GRID:
            t0 = time.time()
            pipe = finetune(base, lv, cov, known, fit_end, use_cov, mode, lr, steps)
            sc = val_score(predict_raw(pipe, lv, cov, known, dates, use_cov), T)
            rows.append({"wariant": vname, "tryb": mode, "lr": lr, "kroki": steps, **sc, "sekundy": round(time.time() - t0)})
            print(rows[-1], flush=True)
            del pipe
            torch.cuda.empty_cache()
            pd.DataFrame(rows).to_csv(SEL_PATH, index=False)
    sel = pd.DataFrame(rows)
    best = {}
    for vname in VARIANTS:
        s = sel[(sel.wariant == vname) & (sel.kroki > 0)].sort_values("qlike_sr").iloc[0]
        best[vname] = {"tryb": s.tryb, "lr": float(s.lr), "kroki": int(s.kroki)}
    json.dump(best, open(BEST_PATH, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("Najlepsze:", best)


def frames(raw, T, cal, mask, name, scheme) -> list:
    out = []
    for h in HORIZONS:
        y = T[f"y{h}"].reindex(raw.index)
        te = mask & y.notna().to_numpy()
        shift, scale = cal[h]
        out.append(pd.DataFrame({"date": raw.index[te], "h": h, "scheme": scheme, "model": name, "y": y[te].to_numpy(),
                                 "pred_log": raw[f"r{h}"][te].to_numpy() + shift,
                                 "pred_var": np.exp(raw[f"r{h}"][te].to_numpy()) * scale}))
    return out


PARTS = os.path.join(OUT, "ft_parts")


def final(do_b: bool = True):
    from chronos import Chronos2Pipeline
    lv, cov, known, T = load_series()
    best = json.load(open(BEST_PATH, encoding="utf-8"))
    base = Chronos2Pipeline.from_pretrained(CHRONOS_MODEL, device_map=DEV)
    os.makedirs(PARTS, exist_ok=True)
    names = []
    for k, (vname, use_cov) in enumerate(VARIANTS.items()):
        cfg = best[vname]
        name = f"Chronos-2 dostrojony: {vname}"
        names.append(name)
        t0 = time.time()
        # A: raz na danych do 12.2024; kalibracja na prognozach z 2024 r.
        pa = os.path.join(PARTS, f"v{k}_A.parquet")
        pipe_a = None
        if not os.path.exists(pa):
            pipe_a = finetune(base, lv, cov, known, TRAIN_END, use_cov, cfg["tryb"], cfg["lr"], cfg["kroki"])
            dates = [d for d in lv.index if d >= VAL_START]
            raw = predict_raw(pipe_a, lv, cov, known, dates, use_cov)
            cal = calibrate(raw, T, lambda h: (raw.index <= TRAIN_END - pd.Timedelta(days=h)))
            pd.concat(frames(raw, T, cal, raw.index >= TEST_START, name, "A"), ignore_index=True).to_parquet(pa)
            print(f"  {name} A: {time.time() - t0:.0f} s", flush=True)
        if not do_b:
            continue
        # B: co miesiąc dostrojenie od nowa (model bazowy, ustawienia jak w A) na wszystkich danych do końca
        # poprzedniego miesiąca; kalibracja na prognozach z 365 dni przed miesiącem prognozy
        refits = list(pd.date_range(TEST_START, lv.index.max(), freq="MS"))
        ends = refits[1:] + [lv.index.max() + pd.Timedelta(days=1)]
        for R, Rn in zip(refits, ends):
            pb = os.path.join(PARTS, f"v{k}_B_{R:%Y-%m}.parquet")
            if os.path.exists(pb):
                continue
            end = R - pd.Timedelta(days=1)
            if end <= TRAIN_END:
                if pipe_a is None:
                    pipe_a = finetune(base, lv, cov, known, TRAIN_END, use_cov, cfg["tryb"], cfg["lr"], cfg["kroki"])
                pipe = pipe_a
            else:
                pipe = finetune(base, lv, cov, known, end, use_cov, cfg["tryb"], cfg["lr"], cfg["kroki"])
            dates = [d for d in lv.index if end - pd.Timedelta(days=365 + H) < d < Rn]
            raw = predict_raw(pipe, lv, cov, known, dates, use_cov)
            cal = calibrate(raw, T, lambda h: (raw.index <= end - pd.Timedelta(days=h)) & (raw.index > end - pd.Timedelta(days=365 + h)))
            pd.concat(frames(raw, T, cal, (raw.index >= R) & (raw.index < Rn), name, "B"), ignore_index=True).to_parquet(pb)
            del pipe
            torch.cuda.empty_cache()
            print(f"    {name} B {R:%Y-%m}: {time.time() - t0:.0f} s", flush=True)
        pipe_a = None
        torch.cuda.empty_cache()
    files = [f for f in os.listdir(PARTS) if f.endswith(".parquet")]
    new = pd.concat([pd.read_parquet(os.path.join(PARTS, f)) for f in sorted(files)], ignore_index=True)
    new = new[new["model"].isin(names)]
    path = os.path.join(OUT, "preds_deep.parquet")
    old = pd.read_parquet(path)
    pd.concat([old[~old["model"].isin(names)], new], ignore_index=True).to_parquet(path)
    print(f"Zapisano {path}: " + ", ".join(f"{m} {s}: {n}" for (m, s), n in new.groupby(["model", "scheme"]).size().items()))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--select", action="store_true")
    ap.add_argument("--final", action="store_true")
    ap.add_argument("--no-b", action="store_true")
    a = ap.parse_args()
    if a.select:
        select()
    if a.final:
        final(do_b=not a.no_b)


if __name__ == "__main__":
    main()
