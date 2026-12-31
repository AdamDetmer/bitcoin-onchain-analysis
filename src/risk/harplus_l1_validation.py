"""Domknięcie wariantu HAR+_H8_L1:
  1. Dobór jednej wspólnej kary L1 pod łączną stratę FZ0 (1%, 2,5%, 5%) — dokładnie metrykę oceny H8!
  2. Test placebo z cyklicznym przesunięciem w czasie dla HAR+_H8_L1 (fałszywy tłum, >= 90 dni przesunięcia).
  3. Wrażliwość blokowa (circular moving-block bootstrap: 1, 5, 10, 20, 30, 60 dni) oraz leave-one-quarter-out
     i leave-one-year-out dla HAR+_H8_L1 względem HAR + rynek oraz HAR+ (wzór: src/risk/h8_block_sensitivity.py).

Nie zmienia istniejących pipeline'ów ani zamrożonych prerejestracji (H8 v1/v2).

Uruchomienie z katalogu głównego repo (CPU, ok. 2-4 min):
    python -m src.risk.harplus_l1_validation [--placebo 200] [--jobs 6] [--bootstrap 5000]
Wynik:
    data/processed/risk/harplus_l1_validation.json
    reports/figures/harplus_l1_validation.png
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
from scipy.stats import norm
from sklearn.linear_model import QuantileRegressor

import src.risk.var_es as V
from src.forecast.models import OLS
from src.regimes.evaluation import diebold_mariano, fz0_loss, kupiec
from src.risk.anatomy import PERIODS
from src.risk.h8_block_sensitivity import analyze_arrays, normalized_daily_difference
from src.risk.long_eval import ETF, LEVELS, TEST, stress_flags
from src.risk.orderflow_risk import (
    ALPHA_GRID,
    BTC_5M,
    _eval_pair,
    _joint_fz0,
    _run_model,
    _tail_quantiles_l1,
)
from src.risk.placebo import MIN_SHIFT, _data, _losses
from src.risk.stronger_base import STRONG, intraday_features

warnings.filterwarnings("ignore")

OUT_JSON = os.path.join("data", "processed", "risk", "harplus_l1_validation.json")
FIG_PATH = os.path.join("reports", "figures", "harplus_l1_validation.png")


def _joint_fz0_scalar(r: np.ndarray, Q: np.ndarray, E: np.ndarray) -> float:
    """Średnia strata FZ0 na siatce (1%, 2,5%, 5%) dla gotowych kwantyli i ES (kształt n x 3)."""
    tot = 0.0
    for j, lv in enumerate(LEVELS):
        loss = fz0_loss(r, Q[:, j], E[:, j], lv)
        tot += float(np.nanmean(loss))
    return tot / len(LEVELS)


def select_joint_fz0_alpha(Ftr: np.ndarray, ztr: np.ndarray, ratio: dict[float, float]) -> float:
    """Dobór jednej wspólnej kary L1 minimalizującej łączną stratę FZ0 na dwóch chronologicznych
    blokach walidacyjnych w końcowych 30% próby uczącej (bez patrzenia w przyszłość)."""
    n = len(ztr)
    if n < 300:
        return 0.0
    cuts = [int(n * 0.70), int(n * 0.85)]
    best_a, best_score = 0.0, np.inf
    for alpha in ALPHA_GRID:
        scores = []
        for c in cuts:
            va_end = min(c + max(int(n * 0.15), 30), n)
            if va_end - c < 20:
                continue
            Fc, zc = Ftr[:c], ztr[:c]
            Fv, zv = Ftr[c:va_end], ztr[c:va_end]
            Q_list, E_list = [], []
            for lv in LEVELS:
                q0 = float(np.quantile(zc, lv))
                e0 = float(zc[zc <= q0].mean())
                r_lv = e0 / q0 if abs(q0) > 1e-12 else ratio[lv]
                qr = QuantileRegressor(quantile=lv, alpha=alpha, solver="highs").fit(Fc, zc)
                qc = np.clip(qr.predict(Fv), 2 * q0, 0.5 * q0)
                Q_list.append(qc)
                E_list.append(qc * r_lv)
            Q_arr = np.sort(np.column_stack(Q_list), axis=1)
            E_arr = np.sort(np.column_stack(E_list), axis=1)
            scores.append(_joint_fz0_scalar(zv, Q_arr, E_arr))
        s = float(np.mean(scores)) if scores else np.inf
        if s < best_score:
            best_score, best_a = s, alpha
    return best_a


def run_fz0_cv_model(
    X: pd.DataFrame,
    y1: pd.Series,
    rn: pd.Series,
    refits: list[pd.Timestamp],
    ends: list[pd.Timestamp],
    model_name: str,
    scale_cols: list[str],
    tail_cols: list[str],
) -> tuple[pd.DataFrame, list[dict]]:
    """Miesięczne prognozy OOS z jedną wspólną karą L1 dobieraną raz w roku pod łączną stratę FZ0."""
    idx = X.index
    frames, meta = [], []
    cached_year: int | None = None
    cached_alpha: float = 0.0
    for R, Rn in zip(refits, ends):
        train = idx <= R - pd.Timedelta(days=2)
        seg = (idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2))
        fdates = idx[seg] + pd.Timedelta(days=1)
        ok = train & y1.notna().to_numpy()
        m = OLS(scale_cols).fit(X[ok], y1[ok].to_numpy())
        s_tr = np.sqrt(m.predict_var(X[train]))
        z_raw = (rn[train] / s_tr).to_numpy()
        keep = np.isfinite(z_raw)
        ztr = z_raw[keep]
        sig = np.sqrt(m.predict_var(X[seg]))
        ratio = {}
        for lv in LEVELS:
            q = float(np.quantile(ztr, lv))
            e = float(ztr[ztr <= q].mean())
            ratio[lv] = e / q
        F = X[tail_cols]
        mu, sd = F[train].mean(), F[train].std().replace(0, 1).fillna(1)
        Ftr = ((F[train] - mu) / sd).fillna(0).to_numpy()[keep]
        Fse = ((F[seg] - mu) / sd).fillna(0).to_numpy()
        if cached_year != R.year:
            cached_alpha = select_joint_fz0_alpha(Ftr, ztr, ratio)
            cached_year = R.year
        fixed = {lv: cached_alpha for lv in LEVELS}
        Q, E, _ = _tail_quantiles_l1(Ftr, ztr, Fse, ratio, use_cv=False, fixed_alphas=fixed)
        frames.append(V._rows(
            fdates, model_name, rn[seg].to_numpy(), sig,
            {lv: sig * Q[lv] for lv in LEVELS},
            {lv: sig * E[lv] for lv in LEVELS},
        ))
        meta.append({"date": str(R.date()), "alpha_joint": float(cached_alpha)})
    return pd.concat(frames, ignore_index=True).dropna(subset=["r"]), meta


def _placebo_one(
    shift: int,
    X_base: pd.DataFrame,
    y1: pd.Series,
    rn: pd.Series,
    refits: list[pd.Timestamp],
    ends: list[pd.Timestamp],
    scale_cols: list[str],
    tail_cols: list[str],
    ref_losses: dict[float, pd.Series],
    harp_losses: dict[float, pd.Series],
    alpha_schedule: dict[str, dict[float, float]],
) -> dict:
    """Jeden cykl placebo (cykliczne przesunięcie warstw z zachowaniem autokorelacji).
    Aby test 200 przesunięć był szybki i uczciwy, używa stałego harmonogramu kar wyznaczonego
    wcześniej na prawdziwych danych (konserwatywne względem losowego szumu — sprawdzamy samo przesunięcie)."""
    X = X_base.copy()
    X[tail_cols] = np.roll(X[tail_cols].to_numpy(), shift, axis=0)
    idx = X.index
    frames = []
    for R, Rn in zip(refits, ends):
        train = idx <= R - pd.Timedelta(days=2)
        seg = (idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2))
        fdates = idx[seg] + pd.Timedelta(days=1)
        ok = train & y1.notna().to_numpy()
        m = OLS(scale_cols).fit(X[ok], y1[ok].to_numpy())
        s_tr = np.sqrt(m.predict_var(X[train]))
        z_raw = (rn[train] / s_tr).to_numpy()
        keep = np.isfinite(z_raw)
        ztr = z_raw[keep]
        sig = np.sqrt(m.predict_var(X[seg]))
        ratio = {lv: float(ztr[ztr <= np.quantile(ztr, lv)].mean() / np.quantile(ztr, lv)) for lv in LEVELS}
        F = X[tail_cols]
        mu, sd = F[train].mean(), F[train].std().replace(0, 1).fillna(1)
        Ftr = ((F[train] - mu) / sd).fillna(0).to_numpy()[keep]
        Fse = ((F[seg] - mu) / sd).fillna(0).to_numpy()
        fixed = alpha_schedule[str(R.date())]
        Q, E, _ = _tail_quantiles_l1(Ftr, ztr, Fse, ratio, use_cv=False, fixed_alphas=fixed)
        frames.append(V._rows(
            fdates, "PL", rn[seg].to_numpy(), sig,
            {lv: sig * Q[lv] for lv in LEVELS},
            {lv: sig * E[lv] for lv in LEVELS},
        ))
    D = pd.concat(frames, ignore_index=True).dropna(subset=["r"])
    L = _losses(D)
    row: dict[str, float | int] = {"shift": int(shift)}
    for base_key, base_l in (("REF", ref_losses), ("HAR+", harp_losses)):
        J = sum(
            L[lv][["PL"]].join(base_l[lv].rename("B"), how="inner").pipe(lambda d: d / d["B"].mean())
            for lv in LEVELS
        ) / len(LEVELS)
        J = J.dropna()
        for per, d in (
            ("cały", J),
            ("przed", J[J.index < ETF]),
            ("po", J[J.index >= ETF]),
            ("test", J[J.index >= TEST]),
        ):
            row[f"vs_{base_key}_{per}"] = float(100.0 * (d["PL"].mean() / d["B"].mean() - 1.0))
    return row


def _loss_matrix(df: pd.DataFrame, model_a: str, model_b: str, when) -> tuple[pd.DatetimeIndex, np.ndarray, np.ndarray]:
    g = {m: d.set_index("date").sort_index() for m, d in df[df["model"].isin([model_a, model_b])].groupby("model")}
    idx = g[model_a].index.intersection(g[model_b].index)
    idx = idx[when(idx)]
    la = np.column_stack([
        fz0_loss(g[model_a].loc[idx, "r"], g[model_a].loc[idx, f"VaR{lv:g}"], g[model_a].loc[idx, f"ES{lv:g}"], lv)
        for lv in LEVELS
    ])
    lb = np.column_stack([
        fz0_loss(g[model_b].loc[idx, "r"], g[model_b].loc[idx, f"VaR{lv:g}"], g[model_b].loc[idx, f"ES{lv:g}"], lv)
        for lv in LEVELS
    ])
    ok = np.isfinite(la).all(axis=1) & np.isfinite(lb).all(axis=1)
    return idx[ok], la[ok], lb[ok]


def _make_figure(
    placebo_df: pd.DataFrame,
    block_res: dict,
    model_table: list[dict],
) -> None:
    os.makedirs(os.path.dirname(FIG_PATH), exist_ok=True)
    fig, axes = plt.subplots(1, 3, figsize=(15.5, 4.6))

    # Panel 1: Placebo histogram dla HAR+_H8_L1 vs REF (po ETF i 2021-2026)
    ax = axes[0]
    real_full = float(placebo_df["vs_REF_cały"].iloc[0])
    pl_full = placebo_df["vs_REF_cały"].iloc[1:].to_numpy()
    p_full = (1 + (pl_full <= real_full).sum()) / (1 + len(pl_full))
    real_etf = float(placebo_df["vs_REF_po"].iloc[0])
    pl_etf = placebo_df["vs_REF_po"].iloc[1:].to_numpy()
    p_etf = (1 + (pl_etf <= real_etf).sum()) / (1 + len(pl_etf))
    ax.hist(pl_full, bins=22, alpha=0.55, color="#94a3b8", edgecolor="white", label="Placebo 2021–2026")
    ax.axvline(real_full, color="#0f766e", lw=2.3, label=f"2021–2026: {real_full:+.2f}% (p={p_full:.3f})")
    ax.axvline(real_etf, color="#b45309", lw=2.3, ls="--", label=f"po ETF: {real_etf:+.2f}% (p={p_etf:.3f})")
    ax.axvline(0, color="#334155", lw=0.8, ls=":")
    ax.set_title("Placebo z przesunięciem warstw\n(HAR+_H8_L1 vs HAR + rynek)")
    ax.set_xlabel("Zmiana łącznej straty FZ0 (%)")
    ax.set_ylabel("Liczba przesunięć")
    ax.legend(fontsize=8, loc="upper left")
    ax.grid(alpha=0.25)

    # Panel 2: Wrażliwość na długość bloku (95% CI, po ETF)
    ax = axes[1]
    bl = pd.DataFrame(block_res["po_etf_vs_REF"]["block_sensitivity"])
    x = np.arange(len(bl))
    ax.errorbar(
        x, bl["effect_pct"],
        yerr=[bl["effect_pct"] - bl["ci95_low_pct"], bl["ci95_high_pct"] - bl["effect_pct"]],
        fmt="o-", color="#0f766e", capsize=4, lw=1.8, label="HAR+_H8_L1 vs REF (po ETF)"
    )
    bl2 = pd.DataFrame(block_res["full_vs_REF"]["block_sensitivity"])
    ax.errorbar(
        x + 0.14, bl2["effect_pct"],
        yerr=[bl2["effect_pct"] - bl2["ci95_low_pct"], bl2["ci95_high_pct"] - bl2["effect_pct"]],
        fmt="s--", color="#1d4ed8", capsize=4, lw=1.5, label="HAR+_H8_L1 vs REF (2021–2026)"
    )
    ax.axhline(0, color="#334155", lw=0.9, ls=":")
    ax.set_xticks(x + 0.07)
    ax.set_xticklabels([f"{int(b)} d" for b in bl["block_days"]])
    ax.set_title("Wrażliwość na długość bloku\n(bootstrap blokowy 95% CI)")
    ax.set_xlabel("Długość bloku")
    ax.set_ylabel("Zmiana łącznej straty FZ0 (%)")
    ax.legend(fontsize=8)
    ax.grid(alpha=0.25)

    # Panel 3: Leave-one-quarter-out po ETF
    ax = axes[2]
    qs = pd.DataFrame(block_res["po_etf_vs_REF"]["leave_one_quarter_out"])
    colors = ["#0f766e" if v < 0 else "#dc2626" for v in qs["effect_pct"]]
    ax.barh(qs["quarter_removed"], qs["effect_pct"], color=colors, alpha=0.85)
    ax.axvline(block_res["po_etf_vs_REF"]["observed_pct"], color="#1e293b", lw=1.6, ls="--", label="Cały okres po ETF")
    ax.axvline(0, color="#334155", lw=0.8)
    ax.invert_yaxis()
    ax.set_title("Usunięcie jednego kwartału (po ETF)\n(HAR+_H8_L1 vs HAR + rynek)")
    ax.set_xlabel("Zmiana FZ0 po usunięciu kwartału (%)")
    ax.legend(fontsize=8)
    ax.grid(axis="x", alpha=0.25)

    plt.tight_layout()
    plt.savefig(FIG_PATH, dpi=160, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--placebo", type=int, default=200)
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--bootstrap", type=int, default=5000)
    a = ap.parse_args()
    t0 = time.time()

    data = _data()
    X, groups, y1, rn, refits, ends = data
    X = X.copy()
    k5 = pd.read_parquet(BTC_5M, columns=["ts", "close"])
    S_feat = intraday_features(k5).reindex(X.index)
    for c in S_feat:
        X[c] = S_feat[c]
    X["q_x_har"] = X["q_d"] * X["har_d"]

    base = groups["har"] + groups["rynek"]
    strong = base + STRONG
    core = list(V.CORE)

    print("1/3 Liczenie modeli bazowych i obu wersji regularyzacji L1 (pinball vs FZ0)...", flush=True)
    d_ref, _ = _run_model(X, y1, rn, refits, ends, "REF", base, "ols", None, False)
    d_harp, _ = _run_model(X, y1, rn, refits, ends, "HAR+", strong, "ols", None, False)
    d_h8, _ = _run_model(X, y1, rn, refits, ends, "H8", base + core, "ols", core, False)
    d_l1_pb, meta_pb = _run_model(X, y1, rn, refits, ends, "HAR+_H8_L1", strong + core, "ols", core, True)
    d_l1_fz, meta_fz = run_fz0_cv_model(X, y1, rn, refits, ends, "HAR+_H8_L1_FZ0", strong + core, core)

    all_df = pd.concat([d_ref, d_harp, d_h8, d_l1_pb, d_l1_fz], ignore_index=True)
    L = _losses(all_df)

    stress = stress_flags(pd.date_range(V.OOS_START, X.index.max(), freq="D"))
    per_map = dict(PERIODS)
    per_map["stres"] = lambda i: stress.reindex(i).fillna(False).astype(bool).to_numpy()
    per_map["spokoj"] = lambda i: ~stress.reindex(i).fillna(False).astype(bool).to_numpy()

    pairs = [
        ("HAR+_H8_L1_FZ0 vs REF", "HAR+_H8_L1_FZ0", "REF"),
        ("HAR+_H8_L1_FZ0 vs HAR+", "HAR+_H8_L1_FZ0", "HAR+"),
        ("HAR+_H8_L1_FZ0 vs H8", "HAR+_H8_L1_FZ0", "H8"),
        ("HAR+_H8_L1_FZ0 vs HAR+_H8_L1", "HAR+_H8_L1_FZ0", "HAR+_H8_L1"),
        ("HAR+_H8_L1 vs REF", "HAR+_H8_L1", "REF"),
        ("HAR+_H8_L1 vs HAR+", "HAR+_H8_L1", "HAR+"),
        ("HAR+_H8_L1 vs H8", "HAR+_H8_L1", "H8"),
        ("H8 vs REF", "H8", "REF"),
    ]
    rows = []
    for per in ("2021–2026", "przed ETF", "po ETF", "test 2025–2026", "stres", "spokoj"):
        for lbl, m, b in pairs:
            la, lb = _joint_fz0(L, m, b, per_map[per])
            rows.append(_eval_pair(la, lb, per, m, b, "FZ0", lbl))

    # Kalibracja Kupca
    cov = []
    for m in ("REF", "HAR+", "H8", "HAR+_H8_L1", "HAR+_H8_L1_FZ0"):
        g = all_df[all_df["model"] == m].set_index("date").sort_index()
        for per in ("2021–2026", "po ETF"):
            gp = g[per_map[per](g.index)]
            for lv in LEVELS:
                h = (gp["r"] <= gp[f"VaR{lv:g}"]).to_numpy()
                cov.append({
                    "model": m, "okres": per, "poziom": lv,
                    "przekroczenia_pct": float(100.0 * h.mean()),
                    "p_kupiec": float(kupiec(h, lv)),
                })

    # 2/3 Wrażliwość blokowa i leave-one-quarter-out
    print("2/3 Bootstrap blokowy i leave-one-quarter-out...", flush=True)
    block_res = {}
    for key, ma, mb, per in (
        ("po_etf_vs_REF", "HAR+_H8_L1", "REF", "po ETF"),
        ("full_vs_REF", "HAR+_H8_L1", "REF", "2021–2026"),
        ("po_etf_vs_HAR+", "HAR+_H8_L1", "HAR+", "po ETF"),
        ("po_etf_fz0_vs_REF", "HAR+_H8_L1_FZ0", "REF", "po ETF"),
        ("full_fz0_vs_REF", "HAR+_H8_L1_FZ0", "REF", "2021–2026"),
    ):
        idx, la, lb = _loss_matrix(all_df, ma, mb, per_map[per])
        res = analyze_arrays(idx, la, lb, n_boot=a.bootstrap)
        res["observed_pct"] = float(100.0 * normalized_daily_difference(la, lb).mean())
        block_res[key] = res

    # Leave-one-year-out dla HAR+_H8_L1 vs REF
    loyo = []
    idx_f, la_f, lb_f = _loss_matrix(all_df, "HAR+_H8_L1", "REF", per_map["2021–2026"])
    for yr in sorted(idx_f.year.unique()):
        keep = idx_f.year != yr
        d = normalized_daily_difference(la_f[keep], lb_f[keep])
        loyo.append({"year_removed": int(yr), "days_left": int(keep.sum()), "effect_pct": float(100.0 * d.mean())})

    # 3/3 Placebo z przesunięciem w czasie
    print(f"3/3 Test placebo ({a.placebo} losowych przesunięć cyklicznych)...", flush=True)
    alpha_schedule = {r["date"]: {lv: float(r[f"a_{lv:g}"]) for lv in LEVELS} for r in meta_pb}
    ref_losses = {lv: s["REF"].dropna() for lv, s in _losses(d_ref).items()}
    harp_losses = {lv: s["HAR+"].dropna() for lv, s in _losses(d_harp).items()}

    real_row = _placebo_one(0, X, y1, rn, refits, ends, strong + core, core, ref_losses, harp_losses, alpha_schedule)
    rng = np.random.default_rng(0)
    shifts = rng.choice(np.arange(MIN_SHIFT, len(X) - MIN_SHIFT + 1), size=a.placebo, replace=False)
    pl_rows = Parallel(n_jobs=a.jobs)(
        delayed(_placebo_one)(int(s), X, y1, rn, refits, ends, strong + core, core, ref_losses, harp_losses, alpha_schedule)
        for s in shifts
    )
    pl_df = pd.DataFrame([real_row] + pl_rows)
    pl_summary = {}
    for col in [c for c in pl_df.columns if c != "shift"]:
        real_v = float(pl_df[col].iloc[0])
        pl_v = pl_df[col].iloc[1:].to_numpy()
        pl_summary[col] = {
            "real_pct": real_v,
            "placebo_median_pct": float(np.median(pl_v)),
            "placebo_p05_pct": float(np.quantile(pl_v, 0.05)),
            "p_placebo": float((1 + int((pl_v <= real_v).sum())) / (1 + len(pl_v))),
        }

    # Zapisz najpierw JSON (zanim uruchomimy wykres), żeby nie stracić wyników po długim placebo!
    payload = {
        "tests": rows,
        "coverage": cov,
        "alphas_pinball": {c: pd.DataFrame(meta_pb)[c].value_counts().sort_index().to_dict() for c in ("a_0.01", "a_0.025", "a_0.05")},
        "alphas_joint_fz0": pd.DataFrame(meta_fz)["alpha_joint"].value_counts().sort_index().to_dict(),
        "placebo_n": int(a.placebo),
        "placebo_summary": pl_summary,
        "blocks": block_res,
        "leave_one_year_out": loyo,
        "elapsed_s": float(time.time() - t0),
    }
    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    with open(OUT_JSON, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1, default=float)

    # Wykres
    _make_figure(pl_df, block_res, rows)

    # Wydruk
    pd.set_option("display.width", 240)
    R = pd.DataFrame(rows)
    R["wynik"] = [f"{z:+.2f}% (p={p:.3f})" for z, p in zip(R["zmiana_pct"], R["p_jednostronne"])]
    print("\n=== Porównanie FZ0: pinball CV vs joint-FZ0 CV ===")
    print(R.pivot_table(index="test", columns="okres", values="wynik", aggfunc="first", sort=False)[
        ["2021–2026", "przed ETF", "po ETF", "test 2025–2026", "stres", "spokoj"]
    ].to_string())

    print("\n=== Kary L1: pinball vs FZ0 (liczba miesięcy) ===")
    print("pinball:", {c: pd.DataFrame(meta_pb)[c].value_counts().sort_index().to_dict() for c in ("a_0.01", "a_0.025", "a_0.05")})
    print("joint FZ0:", pd.DataFrame(meta_fz)["alpha_joint"].value_counts().sort_index().to_dict())

    print("\n=== Placebo (HAR+_H8_L1, fałszywy tłum) ===")
    print(pd.DataFrame(pl_summary).T.round(4).to_string())

    print("\n=== Bootstrap blokowy (HAR+_H8_L1 vs REF, po ETF) ===")
    print(pd.DataFrame(block_res["po_etf_vs_REF"]["block_sensitivity"]).round(3).to_string(index=False))
    print("\n=== Leave-one-quarter-out (HAR+_H8_L1 vs REF, po ETF) ===")
    print(pd.DataFrame(block_res["po_etf_vs_REF"]["leave_one_quarter_out"]).round(3).to_string(index=False))
    print("\n=== Leave-one-year-out (HAR+_H8_L1 vs REF, 2021–2026) ===")
    print(pd.DataFrame(loyo).round(3).to_string(index=False))

    print(f"\nGotowe w {time.time() - t0:.1f} s -> {OUT_JSON}, {FIG_PATH}")


if __name__ == "__main__":
    main()
