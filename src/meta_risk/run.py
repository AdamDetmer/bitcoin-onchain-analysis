"""Walk-forward trening, kalibracja na Val i uczciwa ewaluacja Out-of-Sample pakietu src/meta_risk.

Uruchomienie z katalogu głównego repo:
    python -m src.meta_risk.run
"""
from __future__ import annotations

import json
import os
from typing import Any

import joblib
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, brier_score_loss, r2_score, roc_auc_score, roc_curve

from src.meta_risk.features import load_leak_free_dataset
from src.meta_risk.models import (
    AllocatorConfig,
    ConformalRiskPredictor,
    CrossLayerTensionHMM,
    VolatilityBreakoutClassifier,
    compute_weights,
    simulate_non_overlapping_portfolio,
)

MODEL_DIR = os.path.join("models", "meta_risk")
REPORT_MD = os.path.join("reports", "meta_risk_report.md")
REPORT_JSON = os.path.join("reports", "meta_risk_metrics.json")
FIG_PATH = os.path.join("reports", "figures", "meta_risk_evaluation.png")

EMBARGO = 24
WF_STEP = 720  # odświeżanie co ~30 dni


def _walk_forward_predict(
    df: pd.DataFrame,
    fcols: list[str],
    start_idx: int,
    end_idx: int,
    step: int = WF_STEP,
) -> dict[str, np.ndarray]:
    """Przewidywanie walk-forward z pełnym 24h embargo przed każdym oknem testowym."""
    length = end_idx - start_idx
    pred_rv = np.zeros(length, dtype=float)
    pred_med = np.zeros(length, dtype=float)
    p_breakout = np.zeros(length, dtype=float)
    p_stress = np.zeros(length, dtype=float)
    tension_anom = np.zeros(length, dtype=float)
    init_scale = 2.0

    last_models: dict[str, Any] = {}
    for s in range(start_idx, end_idx, step):
        e = min(s + step, end_idx)
        tr = df.iloc[: s - EMBARGO]

        cqr = ConformalRiskPredictor(alpha=0.10, eta=0.06)
        cqr.fit(tr[fcols], tr["target_log_rv_24h"].values, tr["target_fwd_return_24h"].values)
        if s == start_idx:
            init_scale = cqr.init_scale

        brk = VolatilityBreakoutClassifier()
        brk.fit(tr[fcols], tr["target_big_move_24h"].values)

        hmm = CrossLayerTensionHMM(n_states=4)
        hmm.fit(tr)

        sl = slice(s - start_idx, e - start_idx)
        rv_hat, med_hat = cqr.predict_raw(df.iloc[s:e][fcols])
        pred_rv[sl] = rv_hat
        pred_med[sl] = med_hat
        p_breakout[sl] = brk.predict_proba(df.iloc[s:e][fcols])

        # Przyczynowe filtrowanie HMM: rozgrzewka na 500h wstecz, zapis wyłącznie [s:e]
        warm = max(0, s - 500)
        hmm_out = hmm.filter_states(df.iloc[warm:e])
        tail_offset = s - warm
        p_stress[sl] = hmm_out["p_stress"][tail_offset:]
        tension_anom[sl] = hmm_out["tension_anomaly"][tail_offset:]

        last_models = {"cqr": cqr, "brk": brk, "hmm": hmm, "tr_rv": np.exp(tr["target_log_rv_24h"].values)}

    # Sekwencyjna adaptacja CQR (ACI) z opóźnieniem 24h na połączonym segmencie
    y_ret = df.iloc[start_idx:end_idx]["target_fwd_return_24h"].values
    q_low = np.zeros(length, dtype=float)
    q_high = np.zeros(length, dtype=float)
    scales = np.zeros(length, dtype=float)
    scale = init_scale
    for t in range(length):
        rad = scale * max(float(pred_rv[t]), 1e-4)
        q_low[t] = pred_med[t] - rad
        q_high[t] = pred_med[t] + rad
        scales[t] = scale
        if t >= EMBARGO:
            rad_lag = scales[t - EMBARGO] * max(float(pred_rv[t - EMBARGO]), 1e-4)
            err_lag = float(abs(y_ret[t - EMBARGO] - pred_med[t - EMBARGO]) > rad_lag)
            scale = float(np.clip(scale * np.exp(0.06 * (err_lag - 0.10)), 0.8, 5.0))

    return {
        "pred_rv": pred_rv,
        "q_med": pred_med,
        "q_low": q_low,
        "q_high": q_high,
        "cqr_width": q_high - q_low,
        "scales": scales,
        "last_scale": np.array([scale]),
        "p_breakout": p_breakout,
        "p_stress": p_stress,
        "tension_anomaly": tension_anom,
        "last_models": last_models,
    }


def _select_allocator_on_val(
    va_df: pd.DataFrame,
    va_pred: dict[str, np.ndarray],
    train_rv: np.ndarray,
) -> tuple[AllocatorConfig, float, dict[str, Any]]:
    """Dobiera parametry alokatora wyłącznie na zbiorze walidacyjnym (maks. Calmar/Sharpe)."""
    best_score = -1e9
    best_cfg = AllocatorConfig()
    best_target_rv = float(np.quantile(train_rv, 0.50))
    best_sim: dict[str, Any] = {}

    for q_rv in (0.40, 0.50, 0.65):
        t_rv = float(np.quantile(train_rv, q_rv))
        for bear_cap in (0.0, 0.15):
            for pullback_cap in (0.45, 0.65):
                for stress_cut in (0.65, 0.80):
                    cfg = AllocatorConfig(
                        target_rv_quantile=q_rv,
                        bear_cap=bear_cap,
                        pullback_cap=pullback_cap,
                        stress_cutoff=stress_cut,
                        stress_scale=0.50,
                    )
                    w = compute_weights(
                        close=va_df["Close"].values,
                        sma_168=va_df["sma_168h"].values,
                        sma_720=va_df["sma_720h"].values,
                        pred_rv=va_pred["pred_rv"],
                        p_stress=va_pred["p_stress"],
                        target_rv=t_rv,
                        cfg=cfg,
                    )
                    sim = simulate_non_overlapping_portfolio(va_df["target_fwd_return_24h"].values, w)
                    # Cel: poprawa zwrotu i obsunięcia przy rozsądnej ekspozycji >= 20%
                    if sim["avg_exposure"] < 0.20:
                        continue
                    score = sim["sharpe"] + 0.5 * sim["calmar"]
                    if score > best_score:
                        best_score = score
                        best_cfg = cfg
                        best_target_rv = t_rv
                        best_sim = sim
    return best_cfg, best_target_rv, best_sim


def _segment_metrics(df_seg: pd.DataFrame, pred: dict[str, np.ndarray], sim: dict[str, Any]) -> dict[str, Any]:
    y_rv = df_seg["target_log_rv_24h"].values
    y_ret = df_seg["target_fwd_return_24h"].values
    y_brk = df_seg["target_big_move_24h"].values

    pred_log_rv = np.log(np.clip(pred["pred_rv"], 1e-6, None))
    rv_r2 = float(r2_score(y_rv, pred_log_rv))
    rv_rmse = float(np.sqrt(np.mean((y_rv - pred_log_rv) ** 2)))

    cov90 = float(np.mean((y_ret >= pred["q_low"]) & (y_ret <= pred["q_high"])))
    mean_width = float(np.mean(pred["cqr_width"]))

    p_b = pred["p_breakout"]
    brk_auc = float(roc_auc_score(y_brk, p_b))
    brk_ap = float(average_precision_score(y_brk, p_b))
    brk_brier = float(brier_score_loss(y_brk, p_b))
    q80 = np.quantile(p_b, 0.80)
    q20 = np.quantile(p_b, 0.20)
    top20_rate = float(np.mean(y_brk[p_b >= q80]))
    bot20_rate = float(np.mean(y_brk[p_b <= q20]))

    return {
        "start": str(df_seg["timestamp"].iloc[0]),
        "end": str(df_seg["timestamp"].iloc[-1]),
        "n_hours": int(len(df_seg)),
        "log_rv_r2": rv_r2,
        "log_rv_rmse": rv_rmse,
        "cqr_90_coverage": cov90,
        "cqr_mean_width": mean_width,
        "breakout_auc": brk_auc,
        "breakout_pr_auc": brk_ap,
        "breakout_brier": brk_brier,
        "breakout_base_rate": float(np.mean(y_brk)),
        "breakout_top20_rate": top20_rate,
        "breakout_bot20_rate": bot20_rate,
        "breakout_top_bot_lift": float(top20_rate / max(bot20_rate, 1e-6)),
        "portfolio": {k: v for k, v in sim.items() if not isinstance(v, np.ndarray)},
    }


def _plot_evaluation(
    te_df: pd.DataFrame,
    te_pred: dict[str, np.ndarray],
    te_sim: dict[str, Any],
    te_metrics: dict[str, Any],
    out_path: str,
) -> None:
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    fig, axes = plt.subplots(3, 1, figsize=(12, 13), constrained_layout=True)

    # Panel 1: Krzywa kapitału (nienakładające się 24h rebalansowania z kosztem 0.05%)
    ts_d = pd.to_datetime(te_df["timestamp"].values[::24])
    ax = axes[0]
    ax.plot(ts_d, te_sim["bh_equity_curve"], label=f"Buy & Hold BTC ({te_metrics['portfolio']['bh_return']*100:+.1f}%, MDD {te_metrics['portfolio']['bh_max_drawdown']*100:.1f}%)", color="#7f8c8d", lw=1.6)
    ax.plot(ts_d, te_sim["equity_curve"], label=f"RegimeTailAllocator ({te_metrics['portfolio']['net_return']*100:+.1f}%, MDD {te_metrics['portfolio']['max_drawdown']*100:.1f}%, Sharpe {te_metrics['portfolio']['sharpe']:.2f})", color="#1f77b4", lw=2.2)
    ax.axhline(1.0, color="#bdc3c7", ls="--", lw=0.9)
    ax.set_title("Test OOS (2026): Krzywa kapitału — nienakładająca się alokacja 24h (prowizja 0.05% / stronę)")
    ax.set_ylabel("Kapitał (start = 1.0)")
    ax.legend(loc="best")
    ax.grid(alpha=0.25)

    # Panel 2: Conformal 90% Interval vs rzeczywiste 24h zwroty
    ax2 = axes[1]
    y_ret = te_df["target_fwd_return_24h"].values[::24] * 100
    lo = te_pred["q_low"][::24] * 100
    hi = te_pred["q_high"][::24] * 100
    ax2.fill_between(ts_d, lo, hi, color="#3498db", alpha=0.25, label=f"Pasmo CQR 90% (pokrycie empiryczne: {te_metrics['cqr_90_coverage']*100:.1f}%)")
    ax2.plot(ts_d, y_ret, color="#2c3e50", lw=1.0, label="Rzeczywisty zwrot 24h (%)")
    out_mask = (y_ret < lo) | (y_ret > hi)
    ax2.scatter(ts_d[out_mask], y_ret[out_mask], color="#e74c3c", s=16, zorder=5, label="Wyjście poza pasmo 90%")
    ax2.set_title("Test OOS: Adaptacyjne pasmo ryzyka konformalnego (ACI) dla zwrotów 24h")
    ax2.set_ylabel("Zwrot 24h (%)")
    ax2.legend(loc="best")
    ax2.grid(alpha=0.25)

    # Panel 3: Volatility Breakout ROC + podsumowanie decyli
    ax3 = axes[2]
    fpr, tpr, _ = roc_curve(te_df["target_big_move_24h"].values, te_pred["p_breakout"])
    ax3.plot(fpr, tpr, color="#27ae60", lw=2.2, label=f"Volatility Breakout ROC-AUC = {te_metrics['breakout_auc']:.4f} (Top20% vs Bot20% = {te_metrics['breakout_top20_rate']*100:.1f}% vs {te_metrics['breakout_bot20_rate']*100:.1f}%)")
    ax3.plot([0, 1], [0, 1], color="#95a5a6", ls="--", lw=1.0, label="Losowy (0.5000)")
    ax3.set_title("Test OOS: Predykcja ekspansji zmienności (Volatility Breakout 24h)")
    ax3.set_xlabel("False Positive Rate")
    ax3.set_ylabel("True Positive Rate")
    ax3.legend(loc="lower right")
    ax3.grid(alpha=0.25)

    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def _write_markdown_report(
    val_m: dict[str, Any],
    test_m: dict[str, Any],
    cfg: AllocatorConfig,
    top_rv_feats: list[tuple[str, float]],
    top_brk_feats: list[tuple[str, float]],
    out_path: str,
) -> None:
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    vp, tp = val_m["portfolio"], test_m["portfolio"]
    lines = [
        "# Raport nowych modeli `src/meta_risk` (Walk-Forward, zero-leakage)",
        "",
        "Zestawienie wyników **poza próbą (Out-of-Sample)** przy ścisłym zachowaniu porządku czasowego:",
        "- Wszystkie kolumny dzienne w pliku godzinowym przesunięte o `+24h`, a wskaźniki z `sentiment_panel.parquet` (`tlum`, `wieloryby`, `instytucje`, `div_rozrzut`, `skew_25d`, `etf_flow_total_musd`) dołączone jako **zamknięty dzień `D-1`**.",
        "- Walk-forward refit co `720h` (~30 dni) z `24h` embargo przed każdym oknem testowym.",
        f"- Parametry alokatora dobrane wyłącznie na `Val`: `target_rv_quantile={cfg.target_rv_quantile}`, `bear_cap={cfg.bear_cap}`, `pullback_cap={cfg.pullback_cap}`, `stress_cutoff={cfg.stress_cutoff}`.",
        "- Symulacja portfela wykonywana wyłącznie na **nienakładających się 24h przedziałach** z prowizją `0.05%` za stronę.",
        "",
        "## 1. Wyniki na zbiorach `Val` i `Test OOS`",
        "",
        "| Metryka | Val (`75%–90%`) | Test OOS (`90%–100%`) |",
        "| :--- | :---: | :---: |",
        f"| Zakres czasu | `{val_m['start'][:10]}` → `{val_m['end'][:10]}` | `{test_m['start'][:10]}` → `{test_m['end'][:10]}` |",
        f"| **`ConformalRiskPredictor` — `log(RV_24h)` R²** | **{val_m['log_rv_r2']:.4f}** | **{test_m['log_rv_r2']:.4f}** |",
        f"| **`ConformalRiskPredictor` — Pokrycie pasma CQR 90%** | **{val_m['cqr_90_coverage']*100:.2f}%** | **{test_m['cqr_90_coverage']*100:.2f}%** |",
        f"| Średnia szerokość pasma CQR 90% | {val_m['cqr_mean_width']*100:.2f}% | {test_m['cqr_mean_width']*100:.2f}% |",
        f"| **`VolatilityBreakoutClassifier` — ROC-AUC** | **{val_m['breakout_auc']:.4f}** | **{test_m['breakout_auc']:.4f}** |",
        f"| Volatility Breakout — Top 20% vs Bottom 20% (Lift) | {val_m['breakout_top20_rate']*100:.1f}% vs {val_m['breakout_bot20_rate']*100:.1f}% (**{val_m['breakout_top_bot_lift']:.2f}x**) | {test_m['breakout_top20_rate']*100:.1f}% vs {test_m['breakout_bot20_rate']*100:.1f}% (**{test_m['breakout_top_bot_lift']:.2f}x**) |",
        f"| **Portfel: `RegimeTailAllocator` Zwrot Netto** | **{vp['net_return']*100:+.2f}%** | **{tp['net_return']*100:+.2f}%** |",
        f"| Portfel: Buy & Hold BTC (ten sam okres) | {vp['bh_return']*100:+.2f}% | {tp['bh_return']*100:+.2f}% |",
        f"| **Przewaga nad Buy & Hold** | **{vp['excess_return']*100:+.2f} pp** | **{tp['excess_return']*100:+.2f} pp** |",
        f"| **Max Drawdown: Allocator vs Buy & Hold** | **{vp['max_drawdown']*100:.2f}%** vs {vp['bh_max_drawdown']*100:.2f}% | **{tp['max_drawdown']*100:.2f}%** vs {tp['bh_max_drawdown']*100:.2f}% |",
        f"| **Sharpe / Sortino / Calmar (Allocator)** | {vp['sharpe']:.2f} / {vp['sortino']:.2f} / {vp['calmar']:.2f} | **{tp['sharpe']:.2f}** / **{tp['sortino']:.2f}** / **{tp['calmar']:.2f}** |",
        f"| Sharpe Buy & Hold | {vp['bh_sharpe']:.2f} | {tp['bh_sharpe']:.2f} |",
        f"| Średnia ekspozycja na BTC | {vp['avg_exposure']*100:.1f}% | {tp['avg_exposure']*100:.1f}% |",
        "",
        "## 2. Najważniejsze cechy (ważność w ostatnim modelu walk-forward)",
        "",
        "### Prognoza zmienności `log(RV_24h)`",
        *[f"- `{name}`: `{imp:.4f}`" for name, imp in top_rv_feats],
        "",
        "### Prognoza ekspansji zmienności (`VolatilityBreakoutClassifier`)",
        *[f"- `{name}`: `{imp:.4f}`" for name, imp in top_brk_feats],
        "",
        "## 3. Wykres ewaluacyjny",
        "![Ewaluacja meta_risk](figures/meta_risk_evaluation.png)",
    ]
    with open(out_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def main() -> None:
    df, fcols = load_leak_free_dataset()
    n = len(df)
    val_start = int(n * 0.75) + EMBARGO
    val_end = int(n * 0.90)
    test_start = val_end + EMBARGO
    test_end = n

    print(f"Dane bez przecieku: {n:,} godzin, {len(fcols)} cech.")
    print(f"Val:  {df['timestamp'].iloc[val_start]} -> {df['timestamp'].iloc[val_end - 1]} ({val_end - val_start:,}h)")
    print(f"Test: {df['timestamp'].iloc[test_start]} -> {df['timestamp'].iloc[test_end - 1]} ({test_end - test_start:,}h)")

    # 1. Walk-forward na Val + dobór parametrów alokatora tylko na Val
    va_df = df.iloc[val_start:val_end].copy().reset_index(drop=True)
    va_pred = _walk_forward_predict(df, fcols, val_start, val_end)
    train_rv = np.exp(df.iloc[: val_start - EMBARGO]["target_log_rv_24h"].values)
    best_cfg, best_target_rv, va_sim = _select_allocator_on_val(va_df, va_pred, train_rv)
    val_metrics = _segment_metrics(va_df, va_pred, va_sim)

    # 2. Walk-forward na nienaruszonym Test OOS (z zamrożonym best_cfg z Val)
    te_df = df.iloc[test_start:test_end].copy().reset_index(drop=True)
    te_pred = _walk_forward_predict(df, fcols, test_start, test_end)
    te_w = compute_weights(
        close=te_df["Close"].values,
        sma_168=te_df["sma_168h"].values,
        sma_720=te_df["sma_720h"].values,
        pred_rv=te_pred["pred_rv"],
        p_stress=te_pred["p_stress"],
        target_rv=best_target_rv,
        cfg=best_cfg,
    )
    te_sim = simulate_non_overlapping_portfolio(te_df["target_fwd_return_24h"].values, te_w)
    test_metrics = _segment_metrics(te_df, te_pred, te_sim)

    # 3. Eksport finalnego modelu (wytrenowanego na pełnych danych do ostatniej znanej godziny) dla Live Shadow Judge
    os.makedirs(MODEL_DIR, exist_ok=True)
    full_tr = df.iloc[:-EMBARGO]
    final_cqr = ConformalRiskPredictor(alpha=0.10, eta=0.06).fit(
        full_tr[fcols], full_tr["target_log_rv_24h"].values, full_tr["target_fwd_return_24h"].values
    )
    final_brk = VolatilityBreakoutClassifier().fit(full_tr[fcols], full_tr["target_big_move_24h"].values)
    final_hmm = CrossLayerTensionHMM(n_states=4).fit(full_tr)

    psi_cols = [c for c in ("dvol_close", "rv_past_24h", "div_rozrzut", "delta_call_bias_30d", "skew_25d") if c in full_tr.columns]
    psi_ref = {c: full_tr[c].dropna().values[-4000:] for c in psi_cols}

    joblib.dump({
        "cqr": final_cqr,
        "breakout": final_brk,
        "hmm": final_hmm,
        "allocator_config": best_cfg,
        "target_rv": best_target_rv,
        "last_cqr_scale": float(te_pred["last_scale"][0]),
        "feature_cols": fcols,
        "psi_reference": psi_ref,
    }, os.path.join(MODEL_DIR, "bundle.joblib"))

    # Ważności cech
    rv_imp = sorted(zip(fcols, final_cqr.rv_model.feature_importances_), key=lambda x: x[1], reverse=True)[:10]
    brk_imp = sorted(zip(fcols, final_brk.model.feature_importances_), key=lambda x: x[1], reverse=True)[:10]

    _plot_evaluation(te_df, te_pred, te_sim, test_metrics, FIG_PATH)
    _write_markdown_report(val_metrics, test_metrics, best_cfg, rv_imp, brk_imp, REPORT_MD)
    with open(REPORT_JSON, "w", encoding="utf-8") as fh:
        json.dump({"val": val_metrics, "test": test_metrics, "allocator_config": best_cfg.__dict__}, fh, indent=2)

    print("\n=== PODSUMOWANIE TEST OOS (ZERO LEAKAGE) ===")
    print(f"log(RV_24h) R2:        {test_metrics['log_rv_r2']:.4f}")
    print(f"CQR 90% coverage:      {test_metrics['cqr_90_coverage']*100:.2f}% (width {test_metrics['cqr_mean_width']*100:.2f}%)")
    print(f"Breakout ROC-AUC:      {test_metrics['breakout_auc']:.4f} (Top20/Bot20 lift: {test_metrics['breakout_top_bot_lift']:.2f}x)")
    print(f"Allocator Net Return:  {test_metrics['portfolio']['net_return']*100:+.2f}% vs B&H {test_metrics['portfolio']['bh_return']*100:+.2f}%")
    print(f"Allocator MaxDD/Sharpe:{test_metrics['portfolio']['max_drawdown']*100:.2f}% / {test_metrics['portfolio']['sharpe']:.2f} "
          f"(B&H: {test_metrics['portfolio']['bh_max_drawdown']*100:.2f}% / {test_metrics['portfolio']['bh_sharpe']:.2f})")
    print(f"Zapisano raport: {REPORT_MD} oraz wykres: {FIG_PATH}")


if __name__ == "__main__":
    main()
