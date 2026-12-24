"""TimesFM 3.0 (Google, VIII 2026) w turnieju modeli zmienności - nowszy model typu foundation obok Chronos-2.

Te same wejścia i ta sama kalibracja co Chronos-2 bez uczenia (src.forecast.finetune): historia log wariancji BTC (do 1024 dni),
sobota i niedziela jako zmienne znane z góry, a w wariancie "+ rynek i warstwy" przeszłe wartości COV. Prognoza na 30 dni,
rok 2024 tylko do przejścia z log wariancji na wariancję. Bez uczenia, więc scenariusze A i B są identyczne.
Dane treningowe modelu kończą się w XI 2023, więc cały test 2025-2026 jest dla niego nieznany.

USTALONE PRZED URUCHOMIENIEM (24.12.2026): test główny: "TimesFM 3.0: + rynek i warstwy" vs "HAR + rynek + warstwy" uczony co
miesiąc (B), QLIKE, h = 1, 7, 30, DM dwustronny z korektą Holma na 3 horyzonty. Pomocniczo: TimesFM vs Chronos-2 z tymi samymi
wejściami. Bez zmian ustawień po wyniku; prognozy trafiają do turnieju (notebook 04) niezależnie od wyniku.

Uruchomienie z katalogu głównego repo (GPU, kilka minut):
    python -m src.forecast.foundation
Wynik: data/processed/forecast/preds_deep.parquet (dopisane modele), timesfm_tests.json
"""
import json
import os
import time

import numpy as np
import pandas as pd

from src.forecast.deep import CONTEXT, COV
from src.forecast.features import HORIZONS
from src.forecast.finetune import H, KNOWN, VARIANTS, calibrate, frames, load_series
from src.forecast.run import OUT, TEST_START, TRAIN_END, VAL_START

NAME = "TimesFM 3.0"


def predict_raw(f, lv, cov, known, dates, use_cov) -> pd.DataFrame:
    y, k = [], []
    z = [] if use_cov else None
    for d in dates:
        t = lv.loc[:d].iloc[-CONTEXT:]
        y.append(t.to_numpy(np.float32))
        days = t.index.append(pd.date_range(d + pd.Timedelta(days=1), periods=H))         # po dniach historii: panel może mieć lukę
        k.append(known.loc[days, KNOWN].to_numpy(np.float32).T)
        if use_cov:
            z.append(cov.loc[t.index, COV].to_numpy(np.float32).T)
    res = f.predict_batch(contexts=y, horizon=H, past_only_covariates=z, past_future_covariates=k, make_positive=False)
    paths = np.stack([np.asarray(o.forecast).reshape(-1)[:H] for o in res])
    return pd.DataFrame({f"r{h}": np.log(np.exp(paths[:, :h]).mean(axis=1)) for h in HORIZONS}, index=pd.DatetimeIndex(dates))


def tests() -> list[dict]:
    from src.regimes.evaluation import diebold_mariano, qlike
    P = pd.concat([pd.read_parquet(os.path.join(OUT, n)) for n in ("preds.parquet", "preds_deep.parquet")], ignore_index=True)
    P = P[P["scheme"] == "B"]
    P["q"] = qlike(np.exp(P["y"]), P["pred_var"])
    rows = []
    for m, b in [(f"{NAME}: + rynek i warstwy", "HAR + rynek + warstwy"), (f"{NAME}: + rynek i warstwy", "Chronos-2: + rynek i warstwy"),
                 (f"{NAME}: sama zmienność", "Chronos-2: sama zmienność"), (f"{NAME}: sama zmienność", "HAR")]:
        part = []
        for h in HORIZONS:
            x = P[P["h"] == h].pivot(index="date", columns="model", values="q")[[m, b]].dropna()
            t = diebold_mariano(x[m], x[b], lags=max(h, 5))
            part.append({"model": m, "odniesienie": b, "h": h, "n": len(x), "zmiana_pct": 100 * float(x[m].mean() / x[b].mean() - 1), "t": float(t["DM"]), "p": float(t["p"])})
        o, run = np.argsort([p["p"] for p in part]), 0.0
        for i, j in enumerate(o):
            run = max(run, min(1.0, part[j]["p"] * (len(part) - i)))
            part[j]["p_holm"] = run
        rows += part
    return rows


def main() -> None:
    from timesfm3 import ModelConfig, TimesFM3Evaluator
    lv, cov, known, T = load_series()
    f = TimesFM3Evaluator(ModelConfig(checkpoint_path="google/timesfm-3.0-pytorch", per_core_batch_size=16, device="cuda"))
    dates, new = [d for d in lv.index if d >= VAL_START], []
    for v, use_cov in VARIANTS.items():
        t0 = time.time()
        raw = predict_raw(f, lv, cov, known, dates, use_cov)
        cal = calibrate(raw, T, lambda h: raw.index <= TRAIN_END - pd.Timedelta(days=h))
        for s in ("A", "B"):
            new += frames(raw, T, cal, raw.index >= TEST_START, f"{NAME}: {v}", s)
        print(f"  {NAME}, {v}: {len(dates)} prognoz, {time.time() - t0:.0f} s", flush=True)
    path, new = os.path.join(OUT, "preds_deep.parquet"), pd.concat(new, ignore_index=True)
    old = pd.read_parquet(path)
    pd.concat([old[~old["model"].isin(new["model"].unique())], new], ignore_index=True).to_parquet(path)
    rows = tests()
    json.dump(rows, open(os.path.join(OUT, "timesfm_tests.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(pd.DataFrame(rows).round(3).to_string(index=False))


if __name__ == "__main__":
    main()
