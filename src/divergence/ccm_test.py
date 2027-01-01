"""Nieliniowy test przyczynowości Convergent Cross Mapping (CCM; Sugihara i in., 2012)
między warstwami nastrojów/niezgody a zmiennością BTC (uzupełnienie liniowego Grangera z H6).

Konwencja CCM (kluczowa — łatwa do pomylenia!):
  Jeśli zmienna X przyczynowo wpływa na Y (X -> Y), to ślad X zapisuje się w rozmaitości opóźnień
  M_Y. Dlatego testem wpływu X -> Y jest rekonstrukcja X z M_Y (oznaczana `Y xmap X`):
  korelacja ρ(L) między prawdziwym X a X_hat(M_Y) rośnie ze wzrostem długości biblioteki L.

Statystyki i kontrola autokorelacji:
  - Dla każdej pary (warstwa, zmienność) liczymy oba kierunki na trzech epokach:
    2018–2026, przed ETF (< 2024-01-11) oraz po ETF (>= 2024-01-11).
  - Test istotności: porównanie ρ(L_max) z rozkładem 1999 surogatów z losową fazą Fouriera
    (zachowują pełne widmo mocy i autokorelację, niszczą zsynchronizowaną zależność między szeregami).
  - Kryterium „prawdziwe CCM”: ρ(L_max) istotne względem surogatów (p_holm < 0,05) ORAZ
    zbieżność dodatnia Δρ = ρ(L_max) − ρ(L_min) > 0,05.

Poprawki z 31.12.2026 (po przeglądzie pierwszej wersji):
  - 1999 surogatów zamiast 199. Przy 199 najmniejsze możliwe p to 1/200, a po korekcie Holma na 10 testów dokładnie 0,05,
    więc warunek p_holm < 0,05 nigdy nie mógł być spełniony i wynik ujemny był przesądzony z góry;
  - sąsiedzi nie mogą pochodzić z najbliższych dni (okno Theilera, domyślnie 7 dni). Bez tego „podobny stan rynku" to często po prostu wczoraj.

  - korekta Holma obejmuje wszystkie 30 testów naraz. Wcześniej była liczona osobno w każdym z trzech okresów i jeden związek
    (zmienność -> instytucje po ETF-ach) wychodził przez to istotny: p Holma 0,04 w obrębie okresu, 0,12 na całości.

CCM zakłada układ deterministyczny z małą liczbą zmiennych. Rynek nim nie jest, więc to najwyżej sygnał pomocniczy, a nie dowód przyczynowości.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.divergence.ccm_test [--surrogates 1999] [--theiler 7] [--jobs 8]
Wynik:
    data/processed/divergence/ccm_test.json
    reports/figures/ccm_test.png
"""
from __future__ import annotations

import argparse
import json
import os
import time
import warnings

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.spatial import cKDTree

from src.divergence.index import build_index

warnings.filterwarnings("ignore")

PANEL = os.path.join("data", "processed", "sentiment_panel.parquet")
OUT_JSON = os.path.join("data", "processed", "divergence", "ccm_test.json")
FIG_PATH = os.path.join("reports", "figures", "ccm_test.png")
ETF_START = pd.Timestamp("2024-01-11")
LAYERS = ["tlum", "wieloryby", "instytucje", "div_rozrzut", "div_tlum_instytucje"]


def delay_embed(series: np.ndarray, dim: int = 3, tau: int = 1) -> np.ndarray:
    """Osadzenie Takensa (wymiar dim, opóźnienie tau)."""
    x = np.asarray(series, float)
    n = len(x) - (dim - 1) * tau
    if n <= dim + 2:
        raise ValueError("Szereg za krótki do osadzenia opóźnień")
    return np.column_stack([x[k * tau:k * tau + n] for k in range(dim)])


def _neighbours(M: np.ndarray, lib_idx: np.ndarray, dim: int, theiler: int) -> tuple[np.ndarray, np.ndarray]:
    """E+1 najbliższych sąsiadów z biblioteki, odległych w czasie o więcej niż `theiler` dni, i ich wagi."""
    k = dim + 1
    q = min(k + 2 * theiler + 1, len(lib_idx))
    dists, nbrs = cKDTree(M[lib_idx]).query(M[lib_idx], k=q)
    ids = lib_idx[nbrs]
    ok = np.abs(ids - lib_idx[:, None]) > theiler
    if (ok.sum(axis=1) < k).any():
        raise ValueError("Za mała biblioteka na takie okno Theilera")
    pick = np.argsort(~ok, axis=1, kind="stable")[:, :k]          # pierwsze k dozwolonych, w kolejności odległości
    d, idx_global = np.take_along_axis(dists, pick, 1), np.take_along_axis(ids, pick, 1)
    w = np.exp(-d / np.maximum(d[:, :1], 1e-12))
    return idx_global, w / np.maximum(w.sum(axis=1, keepdims=True), 1e-12)


def _simplex_predict_rho(M: np.ndarray, target: np.ndarray, lib_idx: np.ndarray, dim: int, theiler: int = 0, nb: tuple | None = None) -> float:
    """Prognoza simpleksowa z sąsiadów; `nb` pozwala policzyć ich raz dla wielu surogatów."""
    idx_global, w = nb or _neighbours(M, lib_idx, dim, theiler)
    pred = (w * target[idx_global]).sum(axis=1)
    true = target[lib_idx]
    if np.std(pred) < 1e-12 or np.std(true) < 1e-12:
        return 0.0
    return float(np.corrcoef(true, pred)[0, 1])


def ccm_curve(
    source_y: np.ndarray,
    target_x: np.ndarray,
    lib_sizes: list[int],
    dim: int = 3,
    tau: int = 1,
    n_samples: int = 20,
    seed: int = 0,
    theiler: int = 0,
) -> tuple[np.ndarray, np.ndarray]:
    """Krzywa zbieżności CCM dla kierunku `source_y xmap target_x` (czyli test wpływu target_x -> source_y).
    Zwraca (lib_sizes, średnie ρ)."""
    M = delay_embed(source_y, dim=dim, tau=tau)
    tgt = np.asarray(target_x, float)[(dim - 1) * tau:]
    n = len(M)
    rng = np.random.default_rng(seed)
    rhos = []
    for L in lib_sizes:
        L_eff = min(int(L), n)
        if L_eff >= n:
            rhos.append(_simplex_predict_rho(M, tgt, np.arange(n), dim, theiler))
        else:
            vals = [
                _simplex_predict_rho(M, tgt, rng.choice(n, size=L_eff, replace=False), dim, theiler)
                for _ in range(n_samples)
            ]
            rhos.append(float(np.mean(vals)))
    return np.asarray(lib_sizes, int), np.asarray(rhos, float)


def phase_surrogate(x: np.ndarray, rng: np.random.Generator) -> np.ndarray:
    """Surogat z losową fazą Fouriera (zachowuje widmo mocy i autokorelację szeregu)."""
    arr = np.asarray(x, float)
    mu = float(np.mean(arr))
    xc = arr - mu
    fft = np.fft.rfft(xc)
    phases = rng.uniform(0.0, 2.0 * np.pi, size=len(fft))
    phases[0] = 0.0
    if len(xc) % 2 == 0:
        phases[-1] = 0.0
    sur = np.fft.irfft(np.abs(fft) * np.exp(1j * phases), n=len(xc)) + mu
    return sur


def _eval_direction(
    y: np.ndarray,
    x: np.ndarray,
    dim: int,
    tau: int,
    n_surr: int,
    seed: int,
    theiler: int = 7,
) -> dict:
    """Ocenia jeden kierunek `y xmap x` (test x -> y) z surogatami fazowymi dla x."""
    n_emb = len(y) - (dim - 1) * tau
    l_min = max(40, int(0.12 * n_emb))
    l_mid1 = int(0.35 * n_emb)
    l_mid2 = int(0.65 * n_emb)
    libs = sorted({l_min, l_mid1, l_mid2, n_emb})
    _, rhos = ccm_curve(y, x, libs, dim=dim, tau=tau, n_samples=16, seed=seed, theiler=theiler)
    rho_min, rho_max = float(rhos[0]), float(rhos[-1])
    delta_rho = rho_max - rho_min

    # Test surogatowy na L_max (losowe fazy dla target x)
    M = delay_embed(y, dim=dim, tau=tau)
    full_idx = np.arange(len(M))
    rng = np.random.default_rng(seed + 1000)
    nb = _neighbours(M, full_idx, dim, theiler)
    surr_rhos = np.empty(n_surr, float)
    for s in range(n_surr):
        xs = phase_surrogate(x, rng)[(dim - 1) * tau:]
        surr_rhos[s] = _simplex_predict_rho(M, xs, full_idx, dim, nb=nb)
    p_surr = float((1 + int((surr_rhos >= rho_max).sum())) / (1 + n_surr))
    return {
        "n_emb": int(n_emb),
        "libs": [int(v) for v in libs],
        "rhos": [float(v) for v in rhos],
        "rho_Lmin": rho_min,
        "rho_Lmax": rho_max,
        "delta_rho": float(delta_rho),
        "surr_median": float(np.median(surr_rhos)),
        "surr_p95": float(np.quantile(surr_rhos, 0.95)),
        "p_surr": p_surr,
    }


def _holm(pvals: list[float]) -> list[float]:
    arr = np.asarray(pvals, float)
    order = np.argsort(arr)
    out = np.empty_like(arr)
    running = 0.0
    for rank, i in enumerate(order):
        running = max(running, arr[i] * (len(arr) - rank))
        out[i] = min(1.0, running)
    return [float(v) for v in out]


def _make_figure(results: list[dict]) -> None:
    os.makedirs(os.path.dirname(FIG_PATH), exist_ok=True)
    df = pd.DataFrame(results)
    fig, axes = plt.subplots(1, 3, figsize=(15.5, 4.6), sharey=True)
    for ax, per in zip(axes, ("2018–2026", "przed ETF", "po ETF")):
        sub = df[df["okres"] == per]
        layers = list(LAYERS)
        y_pos = np.arange(len(layers))
        h = 0.35
        l2v = [float(sub[(sub["warstwa"] == l) & (sub["kierunek"] == "warstwa -> vol")]["rho_Lmax"].iloc[0]) for l in layers]
        v2l = [float(sub[(sub["warstwa"] == l) & (sub["kierunek"] == "vol -> warstwa")]["rho_Lmax"].iloc[0]) for l in layers]
        ax.barh(y_pos - h / 2, l2v, h, color="#0f766e", label="warstwa → zmienność")
        ax.barh(y_pos + h / 2, v2l, h, color="#b45309", alpha=0.85, label="zmienność → warstwa")
        for i, l in enumerate(layers):
            r_lv = sub[(sub["warstwa"] == l) & (sub["kierunek"] == "warstwa -> vol")].iloc[0]
            if r_lv["p_holm"] < 0.05 and r_lv["delta_rho"] > 0.05:
                ax.text(max(r_lv["rho_Lmax"], 0.01) + 0.015, i - h / 2, "*", color="#0f766e", fontweight="bold", va="center")
            r_vl = sub[(sub["warstwa"] == l) & (sub["kierunek"] == "vol -> warstwa")].iloc[0]
            if r_vl["p_holm"] < 0.05 and r_vl["delta_rho"] > 0.05:
                ax.text(max(r_vl["rho_Lmax"], 0.01) + 0.015, i + h / 2, "*", color="#b45309", fontweight="bold", va="center")
        ax.axvline(0, color="#334155", lw=0.8)
        ax.set_yticks(y_pos)
        ax.set_yticklabels(layers)
        ax.invert_yaxis()
        ax.set_title(f"CCM: {per}")
        ax.set_xlabel("ρ(L_max)  (* p_Holm < 0,05 i Δρ > 0,05)")
        ax.grid(axis="x", alpha=0.25)
    axes[0].legend(fontsize=8, loc="lower right")
    plt.tight_layout()
    plt.savefig(FIG_PATH, dpi=160, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--surrogates", type=int, default=1999)
    ap.add_argument("--theiler", type=int, default=7)
    ap.add_argument("--dim", type=int, default=3)
    ap.add_argument("--tau", type=int, default=1)
    ap.add_argument("--jobs", type=int, default=8)
    a = ap.parse_args()
    t0 = time.time()

    panel = pd.read_parquet(PANEL).sort_values("date").reset_index(drop=True)
    idx = build_index(panel).set_index("date")
    rv = np.log(((100.0 * panel.set_index("date")["rv"]) ** 2).where(lambda s: s > 0))
    df = idx[LAYERS].join(rv.rename("log_rv")).loc["2018-02-01":].dropna()
    # Pierwsze różnice eliminują wspólny trend; dodatkowo wersja na poziomach (opisowo)
    df_std = (df - df.mean()) / df.std()

    periods = {
        "2018–2026": df_std,
        "przed ETF": df_std[df_std.index < ETF_START],
        "po ETF": df_std[df_std.index >= ETF_START],
    }

    tasks = []
    for p_name, sub in periods.items():
        vol = sub["log_rv"].to_numpy()
        for k, lay in enumerate(LAYERS):
            x = sub[lay].to_numpy()
            # Test 1: warstwa -> zmienność (czyli vol xmap lay)
            tasks.append((p_name, lay, "warstwa -> vol", vol, x, k * 10 + 1))
            # Test 2: zmienność -> warstwa (czyli lay xmap vol)
            tasks.append((p_name, lay, "vol -> warstwa", x, vol, k * 10 + 2))

    res_list = Parallel(n_jobs=a.jobs)(
        delayed(_eval_direction)(y, x, a.dim, a.tau, a.surrogates, seed, a.theiler)
        for _, _, _, y, x, seed in tasks
    )
    rows = []
    for (p_name, lay, direction, _, _, _), r in zip(tasks, res_list):
        rows.append({"okres": p_name, "warstwa": lay, "kierunek": direction, **r})

    # Korekta Holma na wszystkie testy naraz (5 wskaźników x 2 kierunki x 3 okresy = 30)
    for r, ph in zip(rows, _holm([r["p_surr"] for r in rows])):
        r["p_holm"] = ph
        r["ccm_istotne"] = bool(ph < 0.05 and r["delta_rho"] > 0.05)

    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    payload = {
        "dim": int(a.dim),
        "tau": int(a.tau),
        "surrogates": int(a.surrogates),
        "theiler": int(a.theiler),
        "n_days_total": int(len(df_std)),
        "results": rows,
        "elapsed_s": float(time.time() - t0),
    }
    with open(OUT_JSON, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1, default=float)

    _make_figure(rows)

    T = pd.DataFrame(rows)
    pd.set_option("display.width", 220)
    print(f"CCM (E={a.dim}, tau={a.tau}, {a.surrogates} surogatów fazowych, n={len(df_std)} dni):")
    print(T[["okres", "warstwa", "kierunek", "n_emb", "rho_Lmin", "rho_Lmax", "delta_rho", "surr_p95", "p_surr", "p_holm", "ccm_istotne"]].round(4).to_string(index=False))
    print(f"\nGotowe w {time.time() - t0:.1f} s -> {OUT_JSON}, {FIG_PATH}")


if __name__ == "__main__":
    main()
