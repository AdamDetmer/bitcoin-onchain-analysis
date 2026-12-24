"""H8 w modelach typu foundation: czy nastroje grup poprawiają VaR i ES także w Chronos-2 (Amazon) i TimesFM 3.0 (Google).

Oba modele są wstępnie wytrenowane na tysiącach szeregów i działają bez uczenia na naszych danych (zero-shot). Dostają historię
dziennych zwrotów BTC (do 1024 dni), dzień tygodnia (znany z góry) i przeszłe wartości zmiennych, a zwracają kwantyle zwrotu na
jutro. To zupełnie inna klasa modeli niż HAR z regresją kwantylową: niczego nie dopasowujemy do nastrojów. Dane treningowe
TimesFM 3.0 kończą się w XI 2023 (karta modelu), więc okres po ETF-ach jest dla niego nieznany; Chronos-2 wydano w X 2025.

Warianty wejść: "zwrot" (sam zwrot), "rynek" (+ log wariancji i 12 zmiennych rynku), "nastroje" (rynek + tłum, wieloryby,
instytucje, rozrzut).
Z kwantyli do VaR/ES: s_t = r_t / q_t, VaR = q * kwantyl z dotychczasowych s, ES = q * średnia dotychczasowych s poza VaR (tylko dni
przed prognozą, historia rosnąca od 07.2019, tak samo w każdym wariancie). q = kwantyl 1% / 2,5% / 5% z Chronos-2; TimesFM podaje
tylko decyle, więc q = kwantyl 10%.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: średnia obu modeli (VaR i ES, równe wagi) z nastrojami vs średnia obu bez nastrojów ("rynek"), łączna strata FZ0
    (1%, 2,5%, 5%), po 11.01.2024, DM jednostronny, p < 0,05;
  - pomocniczo: każdy model osobno, okresy przed ETF / cały / 2025-2026, porównanie z HAR + rynek i z modelem H8, kalibracja;
  - jeśli test główny wyjdzie dodatnio (p < 0,05): placebo z nastrojami przesuniętymi w czasie (--placebo);
  - ustawienia i zmienne bez zmian po obejrzeniu wyników; wszystko raportowane.

Uruchomienie z katalogu głównego repo (GPU, wymaga: pip install --no-deps timesfm==3.0.2; wagi TimesFM 3.0: tylko użytek niekomercyjny):
    python -m src.risk.foundation_var --model chronos
    python -m src.risk.foundation_var --model timesfm
    python -m src.risk.foundation_var --evaluate
Wynik: data/processed/risk/foundation_q_*.parquet (surowe kwantyle), foundation_var.json
"""
from __future__ import annotations

import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
from scipy.stats import norm

from src.risk.long_eval import LEVELS, REF, VAR_ES

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
START, TEST = pd.Timestamp("2019-07-01"), pd.Timestamp("2021-01-01")
CONTEXT = 1024
CORE = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]
VARIANTS = ("zwrot", "rynek", "nastroje")
MODELS = {"chronos": "Chronos-2", "timesfm": "TimesFM 3.0"}
AVG = "Średnia obu"


def load():
    from src.forecast.features import build
    X, groups, _ = build()
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    r = (100 * p["log_return"]).loc["2017-08-18":X.index.max()].fillna(0)
    Z = X[groups["rynek"] + CORE].copy()
    Z.insert(0, "lv", np.log((100 * p["rv"]) ** 2).interpolate(limit_direction="both"))
    Z = Z.reindex(r.index).bfill().ffill()              # bfill dotyczy tylko dni przed 02.2018 (początek zmiennych)
    days = pd.date_range(r.index[0], r.index[-1] + pd.Timedelta(days=1))
    known = np.stack([days.dayofweek == 5, days.dayofweek == 6]).astype(np.float32)
    return r, Z, known, ["lv"] + groups["rynek"]


def items(r, Z, known, cols, days):
    """(zwroty do dnia d, zmienne do dnia d, dzień tygodnia do d+1) dla każdego dnia d."""
    y, z = r.to_numpy(np.float32), Z[cols].to_numpy(np.float32).T if cols else None
    for d in days:
        i = r.index.get_loc(d) + 1
        a = max(0, i - CONTEXT)
        yield y[a:i], None if z is None else z[:, a:i], known[:, a:i + 1]


def chronos_q(rows) -> np.ndarray:
    from chronos import Chronos2Pipeline
    pipe = Chronos2Pipeline.from_pretrained("amazon/chronos-2", device_map="cuda")
    out = {}
    for v, its in rows.items():
        t0, inp = time.time(), []
        for y, z, k in its:
            n = len(y)
            past = {} if z is None else {f"z{j}": z[j] for j in range(len(z))}
            inp.append({"target": y, "past_covariates": {**past, "sob": k[0, :n], "nd": k[1, :n]}, "future_covariates": {"sob": k[0, n:], "nd": k[1, n:]}})
        q, _ = pipe.predict_quantiles(inp, prediction_length=1, quantile_levels=list(LEVELS), batch_size=256)
        out[v] = np.stack([x[0, 0].float().cpu().numpy() for x in q])
        print(f"  Chronos-2, {v}: {len(inp)} prognoz, {time.time() - t0:.0f} s", flush=True)
    return out


def timesfm_q(rows) -> np.ndarray:
    from timesfm3 import ModelConfig, TimesFM3Evaluator
    f = TimesFM3Evaluator(ModelConfig(checkpoint_path="google/timesfm-3.0-pytorch", per_core_batch_size=16, device="cuda"))
    out = {}
    for v, its in rows.items():
        t0, its = time.time(), list(its)
        res = f.predict_batch(contexts=[y for y, _, _ in its], horizon=1, past_only_covariates=None if its[0][1] is None else [z for _, z, _ in its],
                              past_future_covariates=[k for _, _, k in its], make_positive=False, return_quantiles=True)
        out[v] = np.stack([np.asarray(o.quantiles).reshape(-1)[[0, 0, 0]] for o in res])             # kwantyl 10% dla każdego poziomu
        print(f"  TimesFM 3.0, {v}: {len(its)} prognoz, {time.time() - t0:.0f} s", flush=True)
    return out


def forecast(model: str, variants=VARIANTS, shift: int = 0, last: int | None = None) -> pd.DataFrame:
    r, Z, known, market = load()
    if shift:
        Z[CORE] = np.roll(Z[CORE].to_numpy(), shift, axis=0)
    days = r.index[r.index >= START][:-1]
    days = days[-last:] if last else days
    cols = {"zwrot": [], "rynek": market, "nastroje": market + CORE}
    q = {"chronos": chronos_q, "timesfm": timesfm_q}[model]({v: items(r, Z, known, cols[v], days) for v in variants})
    return pd.concat([pd.DataFrame(a, columns=[f"q{lv:g}" for lv in LEVELS]).assign(date=days + pd.Timedelta(days=1), r=r.shift(-1).reindex(days).to_numpy(), wariant=v) for v, a in q.items()], ignore_index=True)


def to_var_es(g: pd.DataFrame, name: str) -> pd.DataFrame:
    g = g.sort_values("date").reset_index(drop=True)
    r, out = g["r"].to_numpy(), g[["date", "r"]].assign(model=name)
    t0 = int((g["date"] < TEST).sum())
    for lv in LEVELS:
        q = np.minimum(g[f"q{lv:g}"].to_numpy(), -0.05)
        s = r / q
        V, E = np.full(len(r), np.nan), np.full(len(r), np.nan)
        for t in range(t0, len(r)):
            m = max(np.quantile(s[:t], 1 - lv), 0.1)
            V[t], E[t] = m * q[t], s[:t][s[:t] >= m].mean() * q[t]
        out[f"VaR{lv:g}"], out[f"ES{lv:g}"] = V, E
    return out.iloc[t0:]


def frames(Q: dict) -> pd.DataFrame:
    parts = {(m, v): to_var_es(q[q["wariant"] == v], f"{MODELS[m]}: {v}") for m, q in Q.items() for v in q["wariant"].unique()}
    num = [c for c in next(iter(parts.values())).columns if c[:2] in ("Va", "ES")]
    for v in {k[1] for k in parts}:
        a, b = (parts[(m, v)].set_index("date") for m in MODELS)
        parts[(AVG, v)] = pd.concat([a["r"], (a[num] + b[num]) / 2], axis=1).reset_index().assign(model=f"{AVG}: {v}")
    return pd.concat(parts.values(), ignore_index=True)


def joint(L: dict, when) -> pd.DataFrame:
    return sum(x[when(x.index)] / x.loc[when(x.index), REF].mean() for x in L.values()) / len(LEVELS)


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    from src.risk.anatomy import PERIODS
    from src.risk.eval_tools import calibration
    from src.risk.placebo import TAIL, _losses
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", choices=list(MODELS))
    ap.add_argument("--last", type=int, help="próba techniczna: tylko ostatnie N dni, bez zapisu")
    ap.add_argument("--placebo", type=int, default=0)
    ap.add_argument("--evaluate", action="store_true")
    a = ap.parse_args()
    path = lambda m: os.path.join(OUT, f"foundation_q_{m}.parquet")
    if a.model:
        q = forecast(a.model, last=a.last)
        print(q.groupby("wariant", sort=False)[[c for c in q if c[0] == "q"]].describe().T.round(2).to_string()) if a.last else q.to_parquet(path(a.model), index=False)
    if not a.evaluate:
        return
    D = pd.read_parquet(VAR_ES)
    F = pd.concat([D[D["model"].isin([REF, TAIL])], frames({m: pd.read_parquet(path(m)) for m in MODELS})], ignore_index=True)
    L = {lv: x.dropna() for lv, x in _losses(F).items()}
    names = [AVG, *MODELS.values()]
    pairs = [("główny" if n == AVG else "", f"{n}: nastroje", f"{n}: rynek") for n in names] + [("", f"{n}: rynek", f"{n}: zwrot") for n in names] \
        + [("", f"{n}: {v}", REF) for n in names for v in VARIANTS] + [("", f"{AVG}: nastroje", TAIL), ("", TAIL, REF)]
    rows, cal = [], []
    for per, when in PERIODS.items():
        J = joint(L, when)
        for kind, m, b in pairs:
            t = diebold_mariano(J[m], J[b])
            rows.append({"okres": per, "test": kind, "model": m, "odniesienie": b, "n": len(J), "zmiana_pct": 100 * float(J[m].mean() / J[b].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
        for m in [f"{n}: {v}" for n in names for v in VARIANTS]:
            g = F[F["model"] == m].set_index("date").loc[J.index]
            cal += [{"okres": per, "model": m, "poziom": lv, **calibration(g, lv)} for lv in LEVELS]
    json.dump({"tests": rows, "kalibracja": cal}, open(os.path.join(OUT, "foundation_var.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 220)
    T = pd.DataFrame(rows)
    T["wynik"] = [f"{z:+.2f} (p {q:.3f})" for z, q in zip(T["zmiana_pct"], T["p_jednostronne"])]
    print("Dni:", T.groupby("okres", sort=False)["n"].first().to_dict())
    print(T.pivot_table(index=["model", "odniesienie"], columns="okres", values="wynik", aggfunc="first", sort=False).to_string())
    print(pd.DataFrame(cal).query("okres == 'po ETF'").pivot(index="model", columns="poziom", values="przekroczenia_pct").round(1).to_string())


if __name__ == "__main__":
    main()
