"""H7 - obliczenia: kroczący przepływ szoków, przejścia reżimów zależne od niepewności, wkład makro do H8.

  1. Kroczący indeks Diebolda-Yilmaza (okno 250 sesji, co 5 sesji): sieć zwrotów (BTC, S&P 500, złoto,
     dolar, rentowności, ropa, VIX) i sieć zmienności implikowanej (DVOL, VIX, MOVE - zmiany log).
  2. Test H5 dla niepewności: dzienny MS(2)-GARCH-t z przejściami zależnymi od VIX, MOVE, EPU, GPR,
     spreadu Baa (każda osobno vs przejścia stałe) i rozrzutu ponad VIX (czy niezgoda grup to nie
     tylko globalny strach).
  3. Wkład makro do prognozy zmienności (H8): model liniowy HAR + rynek + warstwy z dodatkową grupą
     makro (MOVE, EPU, GPR, spread Baa, krzywa, złoto, korelacja z S&P 500, przepływ szoków do BTC),
     z samym spreadem Baa i bez makro, horyzonty 7 i 30 dni, uczenie raz do 12.2024 i co miesiąc, test 2025-2026,
     test Clarka-Westa (schemat jak w src/forecast/run.py).

Uruchomienie z katalogu głównego repo:
    python -m src.macro.run [--only spillover tvtp h8]
Wynik: data/processed/macro/
"""
import argparse
import os
import time
import warnings

import numpy as np
import pandas as pd

from src.macro.data import daily_frame, uncertainty_frame
from src.macro.spillover import rolling_spillover

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "macro")
RET_NET = ["BTC", "S&P 500", "złoto", "dolar (DXY)", "rentowność 10Y", "ropa WTI", "VIX"]


def run_spillover() -> None:
    D = daily_frame()
    r = rolling_spillover(D[RET_NET], window=250, step=5)
    r.to_parquet(os.path.join(OUT, "spillover_returns.parquet"))
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")
    iv = pd.DataFrame({"BTC (DVOL)": p["dvol_combined"], "VIX": p["vix"], "MOVE": p["move"]}).reindex(D.index)
    ivd = 100 * np.log(iv.where(iv > 0)).diff().loc["2018-01-01":]
    v = rolling_spillover(ivd, window=250, step=5, focus="BTC (DVOL)")
    v.to_parquet(os.path.join(OUT, "spillover_iv.parquet"))
    print(f"  spillover: zwroty {len(r)} okien, zmienność implikowana {len(v)} okien")


def run_tvtp() -> None:
    from src.divergence.index import build_index, future_targets
    from src.regimes.markov import tvtp_test
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    U = uncertainty_frame(panel)
    idx = build_index(panel).set_index("date")
    ft = future_targets(panel).set_index("date")
    r = 100 * panel.set_index("date")["log_return"]
    d = pd.concat([r.rename("r"), U[["VIX", "MOVE", "EPU (polityka gosp. USA)", "GPR (ryzyko geopolityczne)", "spread Baa"]],
                   idx["div_rozrzut"], ft["ret_past30"]], axis=1).loc["2018-02-01":].dropna()
    e = d["r"] - d["r"].mean()
    kw = dict(model="garch", dist="t", mean=False)
    rows, base = [], None
    for z in ["VIX", "MOVE", "EPU (polityka gosp. USA)", "GPR (ryzyko geopolityczne)", "spread Baa"]:
        t0 = time.time()
        o = tvtp_test(e, d[z], base=base, **kw)
        base = o["base"]
        c = o["full"].tvtp_coef
        b_calm = c[(c["reżim (pozostanie w)"] == "spokojny") & (c["zmienna"] == z)].iloc[0]
        rows.append({"zmienna": z, "kontrole": "brak", "LR": o["LR"], "p": o["p"], "b (zostań w spokojnym)": b_calm["coef"],
                     "t": b_calm["t"]})
        print(f"  TVTP {z}: LR {o['LR']:.2f}, p {o['p']:.4f} ({time.time() - t0:.0f} s)")
    o = tvtp_test(e, d["div_rozrzut"], controls=d[["VIX"]], **kw)
    c = o["full"].tvtp_coef
    b_calm = c[(c["reżim (pozostanie w)"] == "spokojny") & (c["zmienna"] == "div_rozrzut")].iloc[0]
    rows.append({"zmienna": "rozrzut trzech grup", "kontrole": "VIX", "LR": o["LR"], "p": o["p"],
                 "b (zostań w spokojnym)": b_calm["coef"], "t": b_calm["t"]})
    print(f"  TVTP rozrzut | VIX: LR {o['LR']:.2f}, p {o['p']:.4f}")
    pd.DataFrame(rows).to_csv(os.path.join(OUT, "tvtp_uncertainty.csv"), index=False)


MACRO_COLS = ["mk_move", "mk_epu", "mk_gpr", "mk_baa", "mk_curve", "mk_gold30", "mk_corr_spx", "mk_spill_to_btc"]


def macro_features(X_index: pd.DatetimeIndex) -> pd.DataFrame:
    """Zmienne makro znane na koniec dnia t (dni kalendarzowe; weekendy - ostatnia znana wartość)."""
    from src.divergence.index import rolling_z
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    U = uncertainty_frame()
    D = daily_frame()
    corr = D["BTC"].rolling(90, min_periods=60).corr(D["S&P 500"])
    spill_path = os.path.join(OUT, "spillover_returns.parquet")
    spill = pd.read_parquet(spill_path)["do BTC"] if os.path.exists(spill_path) else pd.Series(dtype=float)
    F = pd.DataFrame({
        "mk_move": U["MOVE"], "mk_epu": U["EPU (polityka gosp. USA)"], "mk_gpr": U["GPR (ryzyko geopolityczne)"],
        "mk_baa": U["spread Baa"], "mk_curve": U["krzywa 10Y-2Y"],
        "mk_gold30": 100 * np.log(p["gold"]).diff(30),
    })
    F["mk_corr_spx"] = corr.reindex(F.index).ffill(limit=5)
    F["mk_spill_to_btc"] = rolling_z(spill.reindex(F.index).ffill(limit=10)) if len(spill) else np.nan
    return F.reindex(X_index)


def run_h8() -> None:
    from src.forecast.features import build
    from src.forecast.models import OLS
    from src.forecast.run import TEST_START, TRAIN_END
    from src.regimes.evaluation import clark_west, diebold_mariano, qlike
    X, groups, T = build()
    X = X.drop(columns=MACRO_COLS, errors="ignore").join(macro_features(X.index))   # mk_baa jest już w features.build
    base_cols = groups["har"] + groups["rynek"] + ["tlum", "wieloryby", "instytucje", "div_rozrzut"]
    rows, preds = [], []
    for h in (1, 7, 30):
        d = X.join(T[f"y{h}"]).dropna(subset=[f"y{h}"])
        y = d.pop(f"y{h}")
        for scheme in ("A", "B"):
            refits = [TEST_START] if scheme == "A" else list(pd.date_range(TEST_START, d.index.max(), freq="MS"))
            ends = [d.index.max() + pd.Timedelta(days=1)] if scheme == "A" else refits[1:] + [d.index.max() + pd.Timedelta(days=1)]
            out = []
            for R, Rn in zip(refits, ends):
                train = d.index <= (TRAIN_END if scheme == "A" else R - pd.Timedelta(days=1)) - pd.Timedelta(days=h)
                test = (d.index >= R) & (d.index < Rn)
                for name, cols in [("bez makro", base_cols), ("z makro", base_cols + MACRO_COLS),
                                   ("ze spreadem Baa", base_cols + ["mk_baa"])]:
                    m = OLS(cols).fit(d[train], y[train].to_numpy())
                    out.append(pd.DataFrame({"date": d.index[test], "model": name, "y": y[test].to_numpy(),
                                             "pred_log": m.predict(d[test]), "pred_var": m.predict_var(d[test])}))
            P = pd.concat(out)
            P["ql"] = qlike(np.exp(P["y"]), P["pred_var"])
            ql = P.pivot(index="date", columns="model", values="ql")
            pl = P.pivot(index="date", columns="model", values="pred_log")
            yy = P.groupby("date")["y"].first()
            for alt in ("z makro", "ze spreadem Baa"):
                dm = diebold_mariano(ql[alt], ql["bez makro"], lags=max(h, 5))
                cw = clark_west(yy, pl["bez makro"], pl[alt], lags=max(h, 5))
                rows.append({"h": h, "scenariusz": scheme, "wariant": alt,
                             "zmiana QLIKE (%)": 100 * (ql[alt].mean() / ql["bez makro"].mean() - 1),
                             "p DM": dm["p"], "p Clark-West": cw["p"]})
                print(f"  H8 {alt} h={h} {scheme}: {rows[-1]['zmiana QLIKE (%)']:+.1f}%, p DM {dm['p']:.3f}, p CW {cw['p']:.3f}")
            preds.append(P.assign(h=h, scheme=scheme))
    pd.DataFrame(rows).to_csv(os.path.join(OUT, "h8_macro.csv"), index=False)
    pd.concat(preds).to_parquet(os.path.join(OUT, "h8_macro_preds.parquet"))
    # współczynniki modelu z makro (uczenie raz, h = 30) - które zmienne pracują
    d = X.join(T["y30"]).dropna(subset=["y30"])
    y = d.pop("y30")
    m = OLS(base_cols + MACRO_COLS).fit(d[d.index <= TRAIN_END - pd.Timedelta(days=30)], y[d.index <= TRAIN_END - pd.Timedelta(days=30)].to_numpy())
    m.coef.to_frame("coef").to_csv(os.path.join(OUT, "h8_macro_coef.csv"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", nargs="+", choices=["spillover", "tvtp", "h8"])
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    steps = {"spillover": run_spillover, "tvtp": run_tvtp, "h8": run_h8}
    for name in a.only or list(steps):
        t0 = time.time()
        print(f"[{name}]")
        steps[name]()
        print(f"[{name}] {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
