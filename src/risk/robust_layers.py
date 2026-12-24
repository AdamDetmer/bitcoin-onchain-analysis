"""Odporność H8: czy model ogona zależnego od niezgody działa bez pozycji największych traderów Binance.

Analiza miara po mierze (notebook 09, sekcja 6) pokazała, że efekt rozrzutu w H4 i H5 niesie głównie
stosunek long/short największych traderów Binance (miara top_pos_ls w indeksie wielorybów, od 01.2021).
Tu powtarzamy prognozy VaR/ES 1-dniowe (ten sam schemat co src.risk.var_es) dla modeli HAR + rynek,
HAR + rynek + warstwy i modelu ogona zależnego od niezgody - z indeksami pełnymi i bez tej miary.

Uruchomienie z katalogu głównego repo:
    python -m src.risk.robust_layers
Wynik: data/processed/risk/robust_top_traders.csv
"""
import os
import time
import warnings

import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.divergence.index import layer_components
from src.forecast.features import build
from src.forecast.models import OLS
from src.regimes.evaluation import diebold_mariano, fz0_loss

warnings.filterwarnings("ignore")
DROP = ("wieloryby", "top_pos_ls")
PERIODS = {"2021–2026": "2021-01-01", "po ETF": "2024-01-11", "test 2025–2026": "2025-01-01"}
TAIL = "HAR + rynek + warstwy, ogon zależny od niezgody"


def core_without(panel: pd.DataFrame, layer: str, col: str) -> pd.DataFrame:
    comps = layer_components(panel)
    I = {}
    for k, z in comps.items():
        z = z.drop(columns=[col]) if k == layer else z
        I[k] = z.mean(axis=1).where(z.notna().sum(axis=1) >= 2)
    I = pd.DataFrame(I)
    I["div_rozrzut"] = I[["tlum", "wieloryby", "instytucje"]].std(axis=1, ddof=0).where(I.notna().all(axis=1))
    return I


def run(X, groups, T, rn, refits, ends) -> pd.DataFrame:
    har, rynek = groups["har"], groups["rynek"]
    specs = {"HAR + rynek": lambda: OLS(har + rynek), "HAR + rynek + warstwy": lambda: OLS(har + rynek + V.CORE)}
    old_specs, old_tail = V._vol_specs, V.TAIL_MODELS
    V._vol_specs = lambda g: specs                      # wątki (nie procesy) - podmiana widoczna w _vol_step
    V.TAIL_MODELS = {"HAR + rynek + warstwy": TAIL}
    try:
        parts = Parallel(n_jobs=4, prefer="threads")(delayed(V._vol_step)(X, groups, T["y1"], rn, R, Rn)
                                                      for R, Rn in zip(refits, ends))
    finally:
        V._vol_specs, V.TAIL_MODELS = old_specs, old_tail
    D = pd.concat([f for p in parts for f in p]).dropna(subset=["r"])
    return D[D["date"] <= X.index.max()]


def main() -> None:
    t0 = time.time()
    X, groups, T = build()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    p = panel.set_index("date")
    r = (100 * p["log_return"]).loc[X.index.min():]
    rn = r.shift(-1).reindex(X.index)
    refits = list(pd.date_range(V.OOS_START, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]
    X2 = X.copy()
    I = core_without(panel, *DROP)
    for c in V.CORE:
        X2[c] = I[c].reindex(X.index)
    rows = []
    for variant, XX in [("pełne indeksy", X), ("bez pozycji top traderów Binance", X2)]:
        D = run(XX, groups, T, rn, refits, ends)
        for lv in V.LEVELS:
            L = pd.DataFrame({m: fz0_loss(g.set_index("date")["r"], g.set_index("date")[f"VaR{lv:g}"],
                                          g.set_index("date")[f"ES{lv:g}"], lv) for m, g in D.groupby("model")}).dropna()
            for per, start in PERIODS.items():
                Ls = L[L.index >= start]
                for m in (TAIL, "HAR + rynek + warstwy"):
                    rows.append({"indeksy": variant, "model": m, "poziom": lv, "okres": per,
                                 "zmiana FZ0 vs HAR + rynek (%)": 100 * (Ls[m].mean() / Ls["HAR + rynek"].mean() - 1),
                                 "p DM": diebold_mariano(Ls[m], Ls["HAR + rynek"])["p"]})
        print(f"  {variant}: {time.time() - t0:.0f} s", flush=True)
    path = os.path.join(V.OUT, "robust_top_traders.csv")
    pd.DataFrame(rows).to_csv(path, index=False)
    print(f"Gotowe -> {path}")


if __name__ == "__main__":
    main()
