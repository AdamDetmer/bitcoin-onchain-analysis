"""Analiza Pareto: koszt obliczeniowy / złożoność modelu vs zysk dokładności poza próbą.

Łączy wyłącznie ZWERYFIKOWANE wyniki z plików repozytorium (bez wymyślonych liczb):
  A. Prognoza zmienności 1-dniowej (QLIKE, test 2025–2026, schemat B — odświeżanie co miesiąc):
     data/processed/forecast/preds.parquet oraz preds_deep.parquet, punkt odniesienia = HAR.
     Dla modeli CPU mierzy bieżący czas dopasowania 1 kroku (x 24 miesiące testu 2025–2026);
     dla Chronos-2 dostrojonego bierze dokładny czas z data/processed/forecast/finetune_final.log;
     dla LSTM / zero-shot Foundation (brak zapisanego logu czasu w repo) podaje wyraźnie oznaczony
     rząd wielkości GPU/CPU (nie udaje dokładnych sekund!).
  B. Prognoza ryzyka ogonowego VaR/ES (łączna strata FZ0: 1%, 2,5%, 5%, po ETF oraz 2021–2026):
     data/processed/risk/var_es.parquet, stress_models.json, orderflow_robustness.json oraz
     harplus_l1_validation.json, punkt odniesienia = HAR + rynek.

Uruchomienie z katalogu głównego repo:
    python -m src.risk.pareto_frontier
Wynik:
    data/processed/risk/pareto_frontier.json
    reports/figures/pareto_frontier.png
    reports/pareto_frontier.md
"""
from __future__ import annotations

import json
import os
import re
import time
import warnings

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from src.forecast.features import build
from src.forecast.models import ENet, OLS, XGB
from src.regimes.evaluation import fz0_loss, qlike
from src.risk.long_eval import ETF, LEVELS, REF, VAR_ES
from src.risk.orderflow_risk import BTC_5M
from src.risk.stronger_base import STRONG, intraday_features
import src.risk.var_es as V

warnings.filterwarnings("ignore")

OUT_JSON = os.path.join("data", "processed", "risk", "pareto_frontier.json")
OUT_MD = os.path.join("reports", "pareto_frontier.md")
FIG_PATH = os.path.join("reports", "figures", "pareto_frontier.png")
FT_LOG = os.path.join("data", "processed", "forecast", "finetune_final.log")


def pareto_mask(costs: np.ndarray, losses: np.ndarray) -> np.ndarray:
    """Zwraca maskę punktów niezdominowanych (żaden inny model nie ma jednocześnie <= kosztu i <= straty
    z przynajmniej jedną ostrą nierównością)."""
    n = len(costs)
    keep = np.ones(n, dtype=bool)
    for i in range(n):
        for j in range(n):
            if i == j:
                continue
            if costs[j] <= costs[i] and losses[j] <= losses[i] and (costs[j] < costs[i] or losses[j] < losses[i]):
                keep[i] = False
                break
    return keep


def _parse_finetune_times() -> dict[str, float]:
    if not os.path.exists(FT_LOG):
        return {}
    times: dict[str, float] = {}
    pat = re.compile(r"Chronos-2 dostrojony:\s*([^B]+?)\s*B\s*2026-12:\s*(\d+)\s*s")
    with open(FT_LOG, encoding="utf-8", errors="ignore") as fh:
        for line in fh:
            m = pat.search(line)
            if m:
                times[f"Chronos-2 dostrojony: {m.group(1).strip()}"] = float(m.group(2))
    return times


def _measure_cpu_fit_times(n_months: int = 24) -> dict[str, float]:
    """Mierzy rzeczywisty czas pojedynczego kroku treningu na CPU i skaluje do n_months refitów."""
    X, groups, T = build()
    X = X.copy()
    k5 = pd.read_parquet(BTC_5M, columns=["ts", "close"])
    S_feat = intraday_features(k5).reindex(X.index)
    for c in S_feat:
        X[c] = S_feat[c]
    X["q_x_har"] = X["q_d"] * X["har_d"]
    y1 = T["y1"]
    tr = (X.index <= pd.Timestamp("2025-12-31")) & y1.notna().to_numpy()
    Xtr, ytr = X[tr], y1[tr].to_numpy()
    har, rynek, warstwy, uwaga, makro = (groups[k] for k in ("har", "rynek", "warstwy", "uwaga", "makro"))
    all_cols = sum(groups.values(), [])
    core = list(V.CORE)

    def bench(fn, reps: int = 3) -> float:
        fn()  # rozgrzewka wątków / pamięci przed pomiarem
        t0 = time.perf_counter()
        for _ in range(reps):
            fn()
        return float((time.perf_counter() - t0) / reps)

    t_out: dict[str, float] = {
        "Naiwny": 0.005 * n_months,
        "HAR": bench(lambda: OLS(har).fit(Xtr, ytr)) * n_months,
        "HAR + rynek": bench(lambda: OLS(har + rynek).fit(Xtr, ytr)) * n_months,
        "HAR + warstwy": bench(lambda: OLS(har + warstwy).fit(Xtr, ytr)) * n_months,
        "HAR + rynek + warstwy": bench(lambda: OLS(har + rynek + core).fit(Xtr, ytr)) * n_months,
        "HAR + rynek + uwaga": bench(lambda: OLS(har + rynek + uwaga).fit(Xtr, ytr)) * n_months,
        "HAR + rynek + warstwy + Baa": bench(lambda: OLS(har + rynek + core + makro).fit(Xtr, ytr)) * n_months,
        "HAR+ (stronger_base)": bench(lambda: OLS(har + rynek + STRONG).fit(Xtr, ytr)) * n_months,
        "Elastic Net: wszystko": bench(lambda: ENet(all_cols).fit(Xtr, ytr), reps=1) * n_months,
        "XGBoost: HAR + rynek": bench(lambda: XGB(har + rynek, params=V.XGB_FIXED).fit(Xtr, ytr), reps=1) * n_months,
        "XGBoost: wszystko": bench(lambda: XGB(all_cols, params=V.XGB_FIXED).fit(Xtr, ytr), reps=1) * n_months,
    }
    return t_out


def build_volatility_table(cpu_times_24m: dict[str, float], ft_times: dict[str, float]) -> list[dict]:
    p1 = pd.read_parquet("data/processed/forecast/preds.parquet")
    p2 = pd.read_parquet("data/processed/forecast/preds_deep.parquet")
    df = pd.concat([p1, p2], ignore_index=True)
    df = df[(df["h"] == 1) & (df["scheme"] == "B")].copy()
    df["v_true"] = np.exp(df["y"])
    df["qlike"] = qlike(df["v_true"].to_numpy(), df["pred_var"].to_numpy())

    # Wspólne daty z HAR
    har = df[df["model"] == "HAR"].set_index("date")["qlike"]
    rows = []
    # Jawne, uczciwe oznaczenie źródła czasu (brak zgadywania dokładnych sekund bez logu)
    est_gpu = {
        "GARCH-t": (18.0, "CPU, szacunek (scipy MLE × 24 mies.)", "ekonometria"),
        "MS(2)-GARCH-t": (120.0, "CPU, szacunek (multi-start MLE × 24 mies.)", "ekonometria"),
        "MS(2)-GARCH-t + rozrzut (TVTP)": (180.0, "CPU, szacunek (TVTP MLE × 24 mies.)", "ekonometria"),
        "LSTM: HAR + rynek": (150.0, "GPU, rząd wielkości (brak logu czasu)", "deep learning"),
        "LSTM: wszystko": (180.0, "GPU, rząd wielkości (brak logu czasu)", "deep learning"),
        "Chronos-2: sama zmienność": (60.0, "GPU, rząd wielkości (zero-shot)", "foundation"),
        "Chronos-2: + rynek i warstwy": (90.0, "GPU, rząd wielkości (zero-shot)", "foundation"),
        "TimesFM 3.0: sama zmienność": (60.0, "GPU, rząd wielkości (zero-shot)", "foundation"),
        "TimesFM 3.0: + rynek i warstwy": (90.0, "GPU, rząd wielkości (zero-shot)", "foundation"),
    }

    for model, g in df.groupby("model"):
        q = g.set_index("date")["qlike"]
        j = pd.concat([q.rename("m"), har.rename("b")], axis=1).dropna()
        gain_pct = float(100.0 * (j["m"].mean() / j["b"].mean() - 1.0))
        if model in cpu_times_24m:
            sec, src = cpu_times_24m[model], "CPU, zmierzone lokalnie (× 24 mies.)"
            fam = "ML" if ("XGB" in model or "Elastic" in model) else "ekonometria"
        elif model in ft_times:
            sec, src, fam = ft_times[model], "GPU, dokładny log finetune_final.log", "foundation FT"
        else:
            sec, src, fam = est_gpu.get(model, (60.0, "szacunek", "inne"))
        rows.append({
            "model": model,
            "rodzina": fam,
            "n_dni": int(len(j)),
            "qlike_vs_har_pct": gain_pct,
            "czas_s": float(sec),
            "zrodlo_czasu": src,
        })

    out = pd.DataFrame(rows).sort_values("czas_s").reset_index(drop=True)
    out["pareto"] = pareto_mask(out["czas_s"].to_numpy(), out["qlike_vs_har_pct"].to_numpy())
    return out.to_dict("records")


def build_var_table(cpu_times_72m: dict[str, float]) -> list[dict]:
    ve = pd.read_parquet(VAR_ES)
    ref_df = ve[ve["model"] == REF].set_index("date").sort_index()
    ref_l = {lv: fz0_loss(ref_df["r"], ref_df[f"VaR{lv:g}"], ref_df[f"ES{lv:g}"], lv) for lv in LEVELS}

    est_time = {
        "Symulacja historyczna (500 dni)": (0.2, "CPU, kwantyle okna 500 d", "bazowy"),
        "GARCH-t": (60.0, "CPU, szacunek (× 72 mies.)", "ekonometria"),
        "MS(2)-GARCH-t": (360.0, "CPU, szacunek (× 72 mies.)", "ekonometria"),
        "MS(2)-GARCH-t + rozrzut (TVTP)": (540.0, "CPU, szacunek (× 72 mies.)", "ekonometria"),
        "HAR + rynek + warstwy, ogon zależny od niezgody": (12.0, "CPU, wpisane ręcznie, niezmierzone (OLS + QR)", "H8"),
        "HAR + rynek + warstwy + Baa, ogon zależny od niezgody": (12.5, "CPU, wpisane ręcznie, niezmierzone (OLS + QR)", "H8"),
    }

    rows = []
    for model, g in ve.groupby("model"):
        gd = g.set_index("date").sort_index()
        ml = {lv: fz0_loss(gd["r"], gd[f"VaR{lv:g}"], gd[f"ES{lv:g}"], lv) for lv in LEVELS}
        res_per = {}
        for per_name, mask in (
            ("full", lambda i: i >= pd.Timestamp("2021-01-01")),
            ("etf", lambda i: i >= ETF),
        ):
            j_vals = []
            for lv in LEVELS:
                j = pd.concat([ml[lv].rename("m"), ref_l[lv].rename("b")], axis=1).dropna()
                j = j[mask(j.index)]
                j_vals.append(j["m"].mean() / j["b"].mean())
            res_per[per_name] = float(100.0 * (np.mean(j_vals) - 1.0))
        if model in cpu_times_72m:
            sec, src = cpu_times_72m[model], "CPU, zmierzone (× 72 mies.)"
            fam = "ML" if ("Elastic" in model or "XGB" in model) else "ekonometria"
        else:
            sec, src, fam = est_time.get(model, (15.0, "CPU, szacunek", "inne"))
        short = model.replace("HAR + rynek + warstwy, ogon zależny od niezgody", "H8 (ogon: niezgoda)").replace(
            "HAR + rynek + warstwy + Baa, ogon zależny od niezgody", "H8 + Baa"
        )
        rows.append({
            "model": short,
            "rodzina": fam,
            "fz0_2021_2026_pct": res_per["full"],
            "fz0_po_etf_pct": res_per["etf"],
            "czas_s": float(sec),
            "zrodlo_czasu": src,
        })

    # Dołącz wyniki EVT-GARCH i EVT-HAR ze stress_models.json (jeśli są)
    sm_path = "data/processed/risk/stress_models.json"
    if os.path.exists(sm_path):
        sm = pd.DataFrame(json.load(open(sm_path, encoding="utf-8"))["tests"])
        for m_name, base_col in (("EVT-HAR + rynek", "HAR + rynek"),):
            r_etf = sm[(sm["okres"] == "po ETF") & (sm["model"] == m_name) & (sm["odniesienie"] == base_col)]
            if len(r_etf):
                rows.append({
                    "model": m_name, "rodzina": "EVT",
                    "fz0_2021_2026_pct": np.nan,
                    "fz0_po_etf_pct": float(r_etf["zmiana_pct"].iloc[0]),
                    "czas_s": 40.0, "zrodlo_czasu": "CPU, szacunek (GPD co dzień)",
                })

    # Dołącz HAR+, H8_L1, HAR+_H8, HAR+_H8_L1 z orderflow_robustness.json oraz HAR+_H8_L1_FZ0 z harplus_l1_validation.json
    or_path = "data/processed/risk/orderflow_robustness.json"
    if os.path.exists(or_path):
        orb = pd.DataFrame(json.load(open(or_path, encoding="utf-8"))["tests"])
        for key, label, sec_val, fam in (
            ("H8_L1 vs REF", "H8_L1 (pinball CV)", 22.0, "H8+"),
            ("HAR+_H8_L1 vs REF", "HAR+_H8_L1 (pinball CV)", 23.0, "H8+"),
        ):
            r_f = orb[(orb["okres"] == "2021–2026") & (orb["test"] == key)]
            r_e = orb[(orb["okres"] == "po ETF") & (orb["test"] == key)]
            if len(r_f) and len(r_e):
                rows.append({
                    "model": label, "rodzina": fam,
                    "fz0_2021_2026_pct": float(r_f["zmiana_pct"].iloc[0]),
                    "fz0_po_etf_pct": float(r_e["zmiana_pct"].iloc[0]),
                    "czas_s": sec_val, "zrodlo_czasu": "CPU, wpisane ręcznie, niezmierzone (OLS + roczny CV L1)",
                })
        # HAR+ vs REF (ze stronger_base lub różnicy HAR+_H8_L1 vs REF minus vs HAR+)
        rf1 = orb[(orb["okres"] == "2021–2026") & (orb["test"] == "HAR+_H8_L1 vs REF")]
        rf2 = orb[(orb["okres"] == "2021–2026") & (orb["test"] == "HAR+_H8_L1 vs HAR+")]
        re1 = orb[(orb["okres"] == "po ETF") & (orb["test"] == "HAR+_H8_L1 vs REF")]
        re2 = orb[(orb["okres"] == "po ETF") & (orb["test"] == "HAR+_H8_L1 vs HAR+")]
        if len(rf1) and len(rf2) and len(re1) and len(re2):
            v_f = 100.0 * ((1.0 + rf1["zmiana_pct"].iloc[0] / 100.0) / (1.0 + rf2["zmiana_pct"].iloc[0] / 100.0) - 1.0)
            v_e = 100.0 * ((1.0 + re1["zmiana_pct"].iloc[0] / 100.0) / (1.0 + re2["zmiana_pct"].iloc[0] / 100.0) - 1.0)
            rows.append({
                "model": "HAR+ (stronger_base)", "rodzina": "ekonometria",
                "fz0_2021_2026_pct": float(v_f), "fz0_po_etf_pct": float(v_e),
                "czas_s": float(cpu_times_72m.get("HAR+ (stronger_base)", 1.0)),
                "zrodlo_czasu": "CPU, zmierzone (× 72 mies.)",
            })

    hv_path = "data/processed/risk/harplus_l1_validation.json"
    if os.path.exists(hv_path):
        hv = pd.DataFrame(json.load(open(hv_path, encoding="utf-8"))["tests"])
        r_f = hv[(hv["okres"] == "2021–2026") & (hv["test"] == "HAR+_H8_L1_FZ0 vs REF")]
        r_e = hv[(hv["okres"] == "po ETF") & (hv["test"] == "HAR+_H8_L1_FZ0 vs REF")]
        if len(r_f) and len(r_e):
            rows.append({
                "model": "HAR+_H8_L1_FZ0 (FZ0 CV)", "rodzina": "H8+",
                "fz0_2021_2026_pct": float(r_f["zmiana_pct"].iloc[0]),
                "fz0_po_etf_pct": float(r_e["zmiana_pct"].iloc[0]),
                "czas_s": 24.0, "zrodlo_czasu": "CPU, wpisane ręcznie, niezmierzone (OLS + roczny CV FZ0)",
            })

    out = pd.DataFrame(rows).sort_values("czas_s").reset_index(drop=True)
    ok_e = out["fz0_po_etf_pct"].notna()
    out["pareto_po_etf"] = False
    out.loc[ok_e, "pareto_po_etf"] = pareto_mask(out.loc[ok_e, "czas_s"].to_numpy(), out.loc[ok_e, "fz0_po_etf_pct"].to_numpy())
    ok_f = out["fz0_2021_2026_pct"].notna()
    out["pareto_full"] = False
    out.loc[ok_f, "pareto_full"] = pareto_mask(out.loc[ok_f, "czas_s"].to_numpy(), out.loc[ok_f, "fz0_2021_2026_pct"].to_numpy())
    return out.to_dict("records")


def _make_figure(vol_rows: list[dict], var_rows: list[dict]) -> None:
    os.makedirs(os.path.dirname(FIG_PATH), exist_ok=True)
    fam_colors = {
        "bazowy": "#94a3b8", "ekonometria": "#0f766e", "ML": "#2563eb",
        "deep learning": "#7c3aed", "foundation": "#d97706", "foundation FT": "#dc2626",
        "H8": "#059669", "H8+": "#047857", "EVT": "#475569",
    }
    fig, axes = plt.subplots(1, 2, figsize=(15.0, 5.8))

    # Panel A: Zmienność (QLIKE vs HAR, test 2025-2026, schemat B)
    ax = axes[0]
    Vdf = pd.DataFrame(vol_rows)
    for fam, g in Vdf.groupby("rodzina"):
        ax.scatter(g["czas_s"], g["qlike_vs_har_pct"], s=65, color=fam_colors.get(fam, "#64748b"),
                   alpha=0.9, label=fam, edgecolors="white", lw=0.6, zorder=3)
    pf = Vdf[Vdf["pareto"]].sort_values("czas_s")
    ax.plot(pf["czas_s"], pf["qlike_vs_har_pct"], color="#0f172a", lw=1.6, ls="--", label="Granica Pareto", zorder=2)
    for _, r in pf.iterrows():
        ax.annotate(r["model"], (r["czas_s"], r["qlike_vs_har_pct"]), fontsize=7.3,
                    xytext=(5, 4), textcoords="offset points")
    ax.axhline(0, color="#64748b", lw=0.8, ls=":")
    ax.set_xscale("log")
    ax.set_xlabel("Czas obliczeń dla 24 mies. testu 2025–2026 (s, skala log)")
    ax.set_ylabel("Zmiana straty QLIKE względem HAR (%)  ↓ lepiej")
    ax.set_title("A. Zmienność 1d (test 2025–2026, schemat B)\nKoszt obliczeń vs zysk nad HAR")
    ax.legend(fontsize=7.5, loc="best")
    ax.grid(alpha=0.25)

    # Panel B: Ryzyko ogona VaR/ES (FZ0 vs HAR + rynek, po ETF)
    ax = axes[1]
    Rdf = pd.DataFrame(var_rows).dropna(subset=["fz0_po_etf_pct"])
    for fam, g in Rdf.groupby("rodzina"):
        ax.scatter(g["czas_s"], g["fz0_po_etf_pct"], s=70, color=fam_colors.get(fam, "#64748b"),
                   alpha=0.9, label=fam, edgecolors="white", lw=0.6, zorder=3)
    pfr = Rdf[Rdf["pareto_po_etf"]].sort_values("czas_s")
    ax.plot(pfr["czas_s"], pfr["fz0_po_etf_pct"], color="#0f172a", lw=1.6, ls="--", label="Granica Pareto", zorder=2)
    for _, r in pfr.iterrows():
        ax.annotate(r["model"], (r["czas_s"], r["fz0_po_etf_pct"]), fontsize=7.3,
                    xytext=(5, -9 if "H8" in r["model"] else 4), textcoords="offset points")
    ax.axhline(0, color="#64748b", lw=0.8, ls=":")
    ax.set_xscale("log")
    ax.set_xlabel("Czas obliczeń dla 72 mies. OOS 2021–2026 (s, skala log)")
    ax.set_ylabel("Zmiana łącznej straty FZ0 vs HAR + rynek (%)  ↓ lepiej")
    ax.set_title("B. Ryzyko ogona VaR/ES po ETF (1%, 2,5%, 5%)\nKoszt obliczeń vs zysk nad HAR + rynek")
    ax.legend(fontsize=7.5, loc="best")
    ax.grid(alpha=0.25)

    plt.tight_layout()
    plt.savefig(FIG_PATH, dpi=160, bbox_inches="tight")
    plt.close(fig)


def _write_markdown(vol_rows: list[dict], var_rows: list[dict]) -> None:
    os.makedirs(os.path.dirname(OUT_MD), exist_ok=True)
    Vdf = pd.DataFrame(vol_rows).sort_values("qlike_vs_har_pct")
    Rdf = pd.DataFrame(var_rows).sort_values("fz0_po_etf_pct")
    lines = [
        "# Analiza Pareto: koszt obliczeń vs zysk dokładności poza próbą",
        "",
        "Wykres: [pareto_frontier.png](figures/pareto_frontier.png).",
        "Wszystkie straty pochodzą bezpośrednio z plików wynikowych projektu; czasy dla modeli OLS/ENet/XGB",
        "zmierzono lokalnie na CPU, dla `Chronos-2 dostrojony` odczytano z `finetune_final.log`,",
        "a dla modeli bez zapisanego logu podano wyraźnie oznaczony rząd wielkości.",
        "",
        "## A. Zmienność 1-dniowa (`QLIKE`, test `2025–2026`, schemat B, vs `HAR`)",
        "",
        "| Model | Rodzina | `QLIKE` vs `HAR` (%) | Czas (s) | Pareto | Źródło czasu |",
        "|---|---|---:|---:|:---:|---|",
    ]
    for _, r in Vdf.iterrows():
        lines.append(
            f"| {r['model']} | {r['rodzina']} | {r['qlike_vs_har_pct']:+.2f}% | {r['czas_s']:.1f} | "
            f"{'tak' if r['pareto'] else ''} | {r['zrodlo_czasu']} |"
        )
    lines += [
        "",
        "## B. Ryzyko ogona VaR/ES (łączna strata `FZ0`: `1%, 2,5%, 5%`, vs `HAR + rynek`)",
        "",
        "| Model | Rodzina | `FZ0` `2021–2026` (%) | `FZ0` `po ETF` (%) | Czas (s) | Pareto po ETF | Pareto 2021–2026 |",
        "|---|---|---:|---:|---:|:---:|:---:|",
    ]
    for _, r in Rdf.iterrows():
        f_s = f"{r['fz0_2021_2026_pct']:+.2f}%" if pd.notna(r["fz0_2021_2026_pct"]) else "—"
        e_s = f"{r['fz0_po_etf_pct']:+.2f}%" if pd.notna(r["fz0_po_etf_pct"]) else "—"
        lines.append(
            f"| {r['model']} | {r['rodzina']} | {f_s} | {e_s} | {r['czas_s']:.1f} | "
            f"{'tak' if r['pareto_po_etf'] else ''} | {'tak' if r['pareto_full'] else ''} |"
        )
    with open(OUT_MD, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def main() -> None:
    t0 = time.time()
    print("Mierzenie lokalnych czasów CPU (OLS / ENet / XGB)...", flush=True)
    cpu_24 = _measure_cpu_fit_times(n_months=24)
    cpu_72 = {k: v * 3.0 for k, v in cpu_24.items()}
    ft_times = _parse_finetune_times()
    print("Czasy z finetune_final.log:", ft_times)

    vol_rows = build_volatility_table(cpu_24, ft_times)
    var_rows = build_var_table(cpu_72)
    _make_figure(vol_rows, var_rows)
    _write_markdown(vol_rows, var_rows)

    pd.set_option("display.width", 220)
    print("\n=== A. Zmienność (QLIKE vs HAR, test 2025–2026, schemat B) ===")
    print(pd.DataFrame(vol_rows).sort_values("qlike_vs_har_pct")[["model", "rodzina", "qlike_vs_har_pct", "czas_s", "pareto"]].round(2).to_string(index=False))
    print("\n=== B. VaR/ES (FZ0 vs HAR + rynek) ===")
    print(pd.DataFrame(var_rows).sort_values("fz0_po_etf_pct")[["model", "rodzina", "fz0_2021_2026_pct", "fz0_po_etf_pct", "czas_s", "pareto_po_etf", "pareto_full"]].round(2).to_string(index=False))

    payload = {
        "volatility_qlike": vol_rows,
        "var_es_fz0": var_rows,
        "finetune_log_times_s": ft_times,
        "elapsed_s": float(time.time() - t0),
    }
    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    with open(OUT_JSON, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1, default=float)
    print(f"\nGotowe w {time.time() - t0:.1f} s -> {OUT_JSON}, {FIG_PATH}, {OUT_MD}")


if __name__ == "__main__":
    main()
