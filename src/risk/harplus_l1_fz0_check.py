"""Pełny audyt najlepszego modelu ryzyka ogona HAR+_H8_L1_FZ0 + stres-test „Black Swan” na realnych epizodach:
  1. Kalibracja Nolde–Ziegel (wspólny test VaR + ES) i Kupca (1%, 2,5%, 5%).
  2. Bootstrap blokowy (1–60 d), leave-one-quarter-out, leave-one-year-out, rok po roku oraz odrzucenie 5 najlepszych dni.
  3. Porównanie na największych historycznych krachach (LUNA, Celsius/3AC, FTX, carry trade JPY 08.2024, cła 04/10.2025, 2026)
     oraz 10 000 ścieżek bootstrapu blokowego epizodów kryzysowych: REF vs H8 vs H8 z bezpiecznikiem (v2) vs HAR+_H8_L1_FZ0.
  4. Test placebo z przesunięciem cyklicznym (100 losowych przesunięć >= 90 dni) specjalnie dla HAR+_H8_L1_FZ0.

Zapisuje najpierw pełny raport JSON z części 1–3, a następnie uzupełnia o część 4 (placebo).

Uruchomienie z katalogu głównego repo (CPU):
    python -m src.risk.harplus_l1_fz0_check [--placebo 100] [--jobs 16]
Wynik:
    data/processed/risk/harplus_l1_fz0_check.json
    reports/figures/harplus_l1_fz0_check.png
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

import src.risk.var_es as V
from src.forecast.models import OLS
from src.regimes.evaluation import diebold_mariano, fz0_loss, kupiec
from src.risk.anatomy import PERIODS
from src.risk.eval_tools import calibration
from src.risk.h8_block_sensitivity import analyze_arrays, normalized_daily_difference
from src.risk.harplus_l1_validation import _loss_matrix, run_fz0_cv_model
from src.risk.long_eval import ETF, LEVELS, TEST, stress_flags
from src.risk.orderflow_risk import BTC_5M, _eval_pair, _joint_fz0, _run_model, _tail_quantiles_l1
from src.risk.placebo import MIN_SHIFT, _data, _losses
from src.risk.stronger_base import STRONG, intraday_features

warnings.filterwarnings("ignore")

OUT_JSON = os.path.join("data", "processed", "risk", "harplus_l1_fz0_check.json")
FIG_PATH = os.path.join("reports", "figures", "harplus_l1_fz0_check.png")
KEYS = [f"{m}{lv:g}" for m in ("VaR", "ES") for lv in LEVELS]

CRISIS_WINDOWS = [
    ("Chiny / maj 2021", "2021-05-10", "2021-05-25"),
    ("LUNA / maj 2022", "2022-05-05", "2022-05-15"),
    ("Celsius & 3AC / cze 2022", "2022-06-10", "2022-06-20"),
    ("FTX / lis 2022", "2022-11-06", "2022-11-13"),
    ("Carry trade JPY / sie 2024", "2024-08-01", "2024-08-08"),
    ("Cła USA / kwi 2025", "2025-04-02", "2025-04-10"),
    ("Cła Chiny / paź 2025", "2025-10-08", "2025-10-14"),
]


def _placebo_fz0_one(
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
    alpha_schedule: dict[str, float],
) -> dict:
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
        a_val = float(alpha_schedule[str(R.date())])
        Q, E, _ = _tail_quantiles_l1(Ftr, ztr, Fse, ratio, use_cv=False, fixed_alphas={lv: a_val for lv in LEVELS})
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
        for per, d in (("cały", J), ("przed", J[J.index < ETF]), ("po", J[J.index >= ETF]), ("test", J[J.index >= TEST])):
            row[f"vs_{base_key}_{per}"] = float(100.0 * (d["PL"].mean() / d["B"].mean() - 1.0))
    return row


def crisis_episode_bootstrap(all_df: pd.DataFrame, models: list[str], n_paths: int = 10000, seed: int = 42) -> tuple[list[dict], dict]:
    """Odtwarza historyczne okna kryzysowe oraz 10 000 ścieżek bootstrapu blokowego epizodów kryzysowych."""
    by_m = {m: d.set_index("date").sort_index() for m, d in all_df[all_df["model"].isin(models)].groupby("model")}
    ep_rows = []
    pooled_losses: dict[str, list[np.ndarray]] = {m: [] for m in models}
    for name, d0, d1 in CRISIS_WINDOWS:
        t0, t1 = pd.Timestamp(d0), pd.Timestamp(d1)
        idx = by_m["REF"].index
        ix = idx[(idx >= t0) & (idx <= t1)]
        if len(ix) == 0:
            continue
        r = by_m["REF"].loc[ix, "r"]
        base_lv = {}
        for lv in LEVELS:
            base_lv[lv] = float(fz0_loss(r, by_m["REF"].loc[ix, f"VaR{lv:g}"], by_m["REF"].loc[ix, f"ES{lv:g}"], lv).mean())
        row: dict[str, object] = {"epizod": name, "dni": int(len(ix)), "min_zwrot_pct": float(r.min())}
        for m in models:
            g = by_m[m].loc[ix]
            lv_l = np.column_stack([fz0_loss(g["r"], g[f"VaR{lv:g}"], g[f"ES{lv:g}"], lv).to_numpy() for lv in LEVELS])
            # łączna strata w epizodzie (w stosunku do REF)
            rel = float(np.mean([lv_l[:, j].mean() / base_lv[lv] for j, lv in enumerate(LEVELS)]))
            row[f"fz0_{m}"] = 100.0 * (rel - 1.0)
            row[f"hits1_{m}"] = int((g["r"] <= g["VaR0.01"]).sum())
            pooled_losses[m].append(lv_l)
        ep_rows.append(row)

    # 10 000 syntetycznych ścieżek „Black Swan” = losowanie całych epizodów z powtórzeniami
    n_ep = len(ep_rows)
    ref_means = np.vstack(pooled_losses["REF"]).mean(axis=0)
    rng = np.random.default_rng(seed)
    draws = rng.integers(0, n_ep, size=(n_paths, n_ep))
    ep_scores = {
        m: np.array([(pooled_losses[m][k] / ref_means[None, :]).mean(axis=1).sum() for k in range(n_ep)])
        for m in models
    }
    ep_lens = np.array([len(pooled_losses["REF"][k]) for k in range(n_ep)], float)
    tot_len = ep_lens[draws].sum(axis=1)
    bs_summary = {}
    for m in models:
        if m == "REF":
            continue
        vals = 100.0 * (ep_scores[m][draws].sum(axis=1) / tot_len - ep_scores["REF"][draws].sum(axis=1) / tot_len)
        bs_summary[m] = {
            "mediana_pct": float(np.median(vals)),
            "ci95_low_pct": float(np.quantile(vals, 0.025)),
            "ci95_high_pct": float(np.quantile(vals, 0.975)),
            "p_lepszy_niz_REF": float((vals < 0).mean()),
        }
    return ep_rows, bs_summary


def _make_figure(ep_rows: list[dict], block_res: dict, by_year: list[dict], pl_summary: dict | None) -> None:
    os.makedirs(os.path.dirname(FIG_PATH), exist_ok=True)
    fig, axes = plt.subplots(1, 3, figsize=(15.5, 4.7))

    # Panel 1: Rok po roku H8 vs HAR+_H8_L1_FZ0 (FZ0 vs REF)
    ax = axes[0]
    Y = pd.DataFrame(by_year)
    piv = Y.pivot(index="rok", columns="model", values="zmiana_pct")
    x = np.arange(len(piv))
    w = 0.27
    ax.bar(x - w, piv["H8"], w, color="#dc2626", alpha=0.82, label="H8 (oryg.)")
    ax.bar(x, piv["H8_v2_bezp"], w, color="#d97706", alpha=0.85, label="H8 v2 (bezpiecznik)")
    ax.bar(x + w, piv["HAR+_H8_L1_FZ0"], w, color="#0f766e", alpha=0.92, label="HAR+_H8_L1_FZ0")
    ax.axhline(0, color="#334155", lw=0.9)
    ax.set_xticks(x)
    ax.set_xticklabels([str(int(y)) for y in piv.index])
    ax.set_title("Zmiana straty FZ0 vs HAR + rynek\nrok po roku (↓ lepiej)")
    ax.set_ylabel("FZ0 (%)")
    ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=0.25)

    # Panel 2: Kryzysy „Black Swan” (strata FZ0 vs REF)
    ax = axes[1]
    E = pd.DataFrame(ep_rows)
    y_pos = np.arange(len(E))
    h = 0.26
    ax.barh(y_pos - h, E["fz0_H8"], h, color="#dc2626", alpha=0.82, label="H8 (oryg.)")
    ax.barh(y_pos, E["fz0_H8_v2_bezp"], h, color="#d97706", alpha=0.85, label="H8 v2 (bezpiecznik)")
    ax.barh(y_pos + h, E["fz0_HAR+_H8_L1_FZ0"], h, color="#0f766e", alpha=0.92, label="HAR+_H8_L1_FZ0")
    ax.axvline(0, color="#334155", lw=0.9)
    ax.set_yticks(y_pos)
    ax.set_yticklabels(E["epizod"], fontsize=8)
    ax.invert_yaxis()
    ax.set_title("Epizody kryzysowe (FZ0 vs HAR + rynek)\n(↓ lepiej)")
    ax.set_xlabel("Zmiana FZ0 (%)")
    ax.legend(fontsize=7.5)
    ax.grid(axis="x", alpha=0.25)

    # Panel 3: Leave-one-quarter-out po ETF (HAR+_H8_L1_FZ0 vs REF)
    ax = axes[2]
    qs = pd.DataFrame(block_res["po_etf_vs_REF"]["leave_one_quarter_out"])
    colors = ["#0f766e" if v < 0 else "#dc2626" for v in qs["effect_pct"]]
    ax.barh(qs["quarter_removed"], qs["effect_pct"], color=colors, alpha=0.85)
    ax.axvline(block_res["po_etf_vs_REF"]["observed_pct"], color="#1e293b", lw=1.5, ls="--", label="Cały okres po ETF")
    ax.axvline(0, color="#334155", lw=0.8)
    ax.invert_yaxis()
    title_suf = ""
    if pl_summary and "vs_REF_po" in pl_summary:
        title_suf = f"\n(placebo p_po={pl_summary['vs_REF_po']['p_placebo']:.3f}, p_cały={pl_summary['vs_REF_cały']['p_placebo']:.3f})"
    ax.set_title(f"Usunięcie kwartału po ETF (FZ0 CV){title_suf}")
    ax.set_xlabel("Zmiana FZ0 vs REF (%)")
    ax.legend(fontsize=8)
    ax.grid(axis="x", alpha=0.25)

    plt.tight_layout()
    plt.savefig(FIG_PATH, dpi=160, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--placebo", type=int, default=100)
    ap.add_argument("--jobs", type=int, default=16)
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

    print("1/4 Liczenie REF, HAR+, H8, H8_scale, H8_v2_bezp oraz HAR+_H8_L1_FZ0...", flush=True)
    d_ref, _ = _run_model(X, y1, rn, refits, ends, "REF", base, "ols", None, False)
    d_harp, _ = _run_model(X, y1, rn, refits, ends, "HAR+", strong, "ols", None, False)
    d_h8_sc, _ = _run_model(X, y1, rn, refits, ends, "H8_scale", base + core, "ols", None, False)
    d_h8, _ = _run_model(X, y1, rn, refits, ends, "H8", base + core, "ols", core, False)
    d_fz0, meta_fz = run_fz0_cv_model(X, y1, rn, refits, ends, "HAR+_H8_L1_FZ0", strong + core, core)

    # Zbuduj H8 v2 z bezpiecznikiem (DVOL z dnia t > 80. percentyl własnej historii -> stały ogon H8_scale)
    h8_idx = d_h8.set_index("date").sort_index()
    sc_idx = d_h8_sc.set_index("date").sort_index()
    info = stress_flags(h8_idx.index - pd.Timedelta(days=1))
    info.index = h8_idx.index
    safe = h8_idx.copy()
    safe.loc[info, KEYS] = sc_idx.reindex(h8_idx.index).loc[info, KEYS]
    d_safe = safe.assign(model="H8_v2_bezp").reset_index()

    all_df = pd.concat([d_ref, d_harp, d_h8, d_safe, d_fz0], ignore_index=True)
    L = _losses(all_df)

    # Kalibracja Nolde–Ziegel + Kupiec
    cal_rows = []
    for m in ("REF", "HAR+", "H8", "H8_v2_bezp", "HAR+_H8_L1_FZ0"):
        g = all_df[all_df["model"] == m].set_index("date").sort_index()
        for per in ("2021–2026", "po ETF"):
            gp = g[PERIODS[per](g.index)]
            for lv in LEVELS:
                nz = calibration(gp, lv)
                h = (gp["r"] <= gp[f"VaR{lv:g}"]).to_numpy()
                cal_rows.append({"model": m, "okres": per, "poziom": lv, **nz, "p_kupiec": float(kupiec(h, lv))})

    # Rok po roku
    by_year = []
    for yr in sorted(pd.DatetimeIndex(all_df["date"]).year.unique()):
        wy = lambda i, y=yr: (pd.DatetimeIndex(i).year == y)
        for m in ("H8", "H8_v2_bezp", "HAR+_H8_L1_FZ0"):
            la, lb = _joint_fz0(L, m, "REF", wy)
            by_year.append({"rok": int(yr), "model": m, "n": int(len(la)), "zmiana_pct": float(100.0 * (la.mean() / lb.mean() - 1.0))})

    # Drop top 5
    drop5 = {}
    for per, m, b in (
        ("2021–2026", "HAR+_H8_L1_FZ0", "REF"),
        ("po ETF", "HAR+_H8_L1_FZ0", "REF"),
        ("po ETF", "HAR+_H8_L1_FZ0", "HAR+"),
        ("2021–2026", "HAR+_H8_L1_FZ0", "H8_v2_bezp"),
    ):
        la, lb = _joint_fz0(L, m, b, PERIODS[per])
        diff = lb - la
        di = diff.nlargest(5).index
        j = pd.concat([la, lb], axis=1, keys=["a", "b"]).drop(index=di).dropna()
        t = diebold_mariano(j["a"], j["b"])
        drop5[f"{m} vs {b} ({per})"] = {
            "zmiana_pct": float(100.0 * (j["a"].mean() / j["b"].mean() - 1.0)),
            "p_jednostronne": float(norm.cdf(t["DM"])),
            "daty": [str(d.date()) for d in di],
        }

    # Bootstrap blokowy + LOQO + LOYO
    print("2/4 Bootstrap blokowy, LOQO, LOYO i kryzysy Black Swan...", flush=True)
    block_res = {}
    for key, per, mb in (("po_etf_vs_REF", "po ETF", "REF"), ("full_vs_REF", "2021–2026", "REF"), ("po_etf_vs_HAR+", "po ETF", "HAR+")):
        ix, la, lb = _loss_matrix(all_df, "HAR+_H8_L1_FZ0", mb, PERIODS[per])
        r = analyze_arrays(ix, la, lb, n_boot=a.bootstrap)
        r["observed_pct"] = float(100.0 * normalized_daily_difference(la, lb).mean())
        block_res[key] = r

    loyo = []
    ix_f, la_f, lb_f = _loss_matrix(all_df, "HAR+_H8_L1_FZ0", "REF", PERIODS["2021–2026"])
    for yr in sorted(ix_f.year.unique()):
        keep = ix_f.year != yr
        loyo.append({"year_removed": int(yr), "days_left": int(keep.sum()), "effect_pct": float(100.0 * normalized_daily_difference(la_f[keep], lb_f[keep]).mean())})

    # Kryzysy + 10 000 ścieżek bootstrapu
    ep_rows, bs_crisis = crisis_episode_bootstrap(all_df, ["REF", "H8", "H8_v2_bezp", "HAR+_H8_L1_FZ0"], n_paths=10000)

    # Porównanie bezpośrednie HAR+_H8_L1_FZ0 vs H8_v2_bezp
    vs_v2 = []
    stress = stress_flags(pd.date_range(V.OOS_START, X.index.max(), freq="D"))
    per_map = dict(PERIODS)
    per_map["stres"] = lambda i: stress.reindex(i).fillna(False).astype(bool).to_numpy()
    for per in ("2021–2026", "przed ETF", "po ETF", "test 2025–2026", "stres"):
        la, lb = _joint_fz0(L, "HAR+_H8_L1_FZ0", "H8_v2_bezp", per_map[per])
        vs_v2.append(_eval_pair(la, lb, per, "HAR+_H8_L1_FZ0", "H8_v2_bezp", "FZ0", f"FZ0 vs H8_v2 ({per})"))

    # Zapis pośredni (ochrona wyników przed ewentualnym przerwaniem placebo)
    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    payload: dict[str, object] = {
        "calibration": cal_rows,
        "by_year": by_year,
        "drop_top5": drop5,
        "blocks": block_res,
        "leave_one_year_out": loyo,
        "vs_h8_v2": vs_v2,
        "crisis_episodes": ep_rows,
        "crisis_bootstrap_10k": bs_crisis,
        "placebo_n": 0,
        "placebo_summary": {},
    }
    with open(OUT_JSON, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1, default=float)

    # 4/4 Placebo dla HAR+_H8_L1_FZ0
    pl_summary: dict = {}
    if a.placebo > 0:
        print(f"3/4 Test placebo dla HAR+_H8_L1_FZ0 ({a.placebo} przesunięć, {a.jobs} wątków)...", flush=True)
        alpha_sched = {r["date"]: float(r["alpha_joint"]) for r in meta_fz}
        ref_l = {lv: s["REF"].dropna() for lv, s in _losses(d_ref).items()}
        harp_l = {lv: s["HAR+"].dropna() for lv, s in _losses(d_harp).items()}
        real_r = _placebo_fz0_one(0, X, y1, rn, refits, ends, strong + core, core, ref_l, harp_l, alpha_sched)
        shifts = np.random.default_rng(0).choice(np.arange(MIN_SHIFT, len(X) - MIN_SHIFT + 1), size=a.placebo, replace=False)
        pl_rows = Parallel(n_jobs=a.jobs)(
            delayed(_placebo_fz0_one)(int(s), X, y1, rn, refits, ends, strong + core, core, ref_l, harp_l, alpha_sched)
            for s in shifts
        )
        pl_df = pd.DataFrame([real_r] + pl_rows)
        for col in [c for c in pl_df.columns if c != "shift"]:
            rv = float(pl_df[col].iloc[0])
            pv = pl_df[col].iloc[1:].to_numpy()
            pl_summary[col] = {
                "real_pct": rv,
                "placebo_median_pct": float(np.median(pv)),
                "placebo_p05_pct": float(np.quantile(pv, 0.05)),
                "p_placebo": float((1 + int((pv <= rv).sum())) / (1 + len(pv))),
            }
        payload["placebo_n"] = int(a.placebo)
        payload["placebo_summary"] = pl_summary
        payload["elapsed_s"] = float(time.time() - t0)
        with open(OUT_JSON, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=1, default=float)

    print("4/4 Rysowanie wykresu...", flush=True)
    _make_figure(ep_rows, block_res, by_year, pl_summary)

    pd.set_option("display.width", 220)
    print("\n=== HAR+_H8_L1_FZ0 vs H8 v2 (bezpiecznik) ===")
    print(pd.DataFrame(vs_v2)[["okres", "zmiana_pct", "t", "p_jednostronne"]].round(4).to_string(index=False))
    print("\n=== Rok po roku (FZ0 vs REF, %) ===")
    print(pd.DataFrame(by_year).pivot(index="model", columns="rok", values="zmiana_pct").round(2).to_string())
    print("\n=== Kalibracja Nolde–Ziegel / Kupiec (po ETF) ===")
    C = pd.DataFrame([r for r in cal_rows if r["okres"] == "po ETF"])
    C["wynik"] = [f"{r['przekroczenia_pct']:.2f}% (NZ p={r['p']:.2f}, K p={r['p_kupiec']:.2f})" for _, r in C.iterrows()]
    print(C.pivot(index="model", columns="poziom", values="wynik").to_string())
    print("\n=== Epizody kryzysowe „Black Swan” (FZ0 vs REF, %) ===")
    print(pd.DataFrame(ep_rows).round(2).to_string(index=False))
    print("Bootstrap 10 000 ścieżek kryzysowych (vs REF):", json.dumps(bs_crisis, ensure_ascii=False, indent=2))
    print("\n=== Bootstrap blokowy (HAR+_H8_L1_FZ0 vs REF, po ETF) ===")
    print(pd.DataFrame(block_res["po_etf_vs_REF"]["block_sensitivity"]).round(3).to_string(index=False))
    print("\n=== LOYO (HAR+_H8_L1_FZ0 vs REF, 2021–2026) ===")
    print(pd.DataFrame(loyo).round(3).to_string(index=False))
    print("\n=== Drop top 5 ===")
    print(pd.DataFrame(drop5).T.round(4).to_string())
    if pl_summary:
        print("\n=== Placebo (HAR+_H8_L1_FZ0) ===")
        print(pd.DataFrame(pl_summary).T.round(4).to_string())
    print(f"\nGotowe w {time.time() - t0:.1f} s -> {OUT_JSON}, {FIG_PATH}")


if __name__ == "__main__":
    main()
