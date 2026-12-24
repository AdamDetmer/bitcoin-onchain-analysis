"""Czy sygnał pozycji największych traderów z Binance powtarza się na OKX i Bybit (druga lista pomysłów, pkt 10; H4, H8).

Dotąd: sygnał niezgody (H4) i część zysku H8 wiszą na jednej mierze z jednej giełdy (top_pos_ls, Binance BTCUSDT), a pozycje na ETH go nie
powtórzyły (src.risk.positioning). OKX podaje tę samą miarę dla Bitcoina od 02.2024: pozycje największych 5% kont. To najbliższy możliwy
niezależny odpowiednik. Bybit ma tylko proporcję wszystkich kont, więc zastępuje analogiczną miarę tłumu (all_acc_ls).

USTALONE PRZED URUCHOMIENIEM (24.12.2026, przed obejrzeniem korelacji i wyników):
  - z-score liczony tylko z danych OKX (okno 365 dni, min. 120), więc ocena obejmuje dni od pierwszego z-score'u OKX (ok. 06.2024). Wszystkie
    warianty porównujemy na TYCH SAMYCH dniach;
  - test główny H8: OKX w miejsce Binance vs model BEZ pozycji traderów, DM jednostronny, p < 0,05;
  - test główny H4: regresja zmienności kolejnych 30 dni na rozrzucie grup z OKX w miejsce Binance (kontrola HAR i zwrotu, HAC 30), znak dodatni
    i p < 0,05 (dwustronnie). Dni jest mało (ok. 900, czyli 30 niezależnych okresów), więc brak istotności nie obala sygnału;
  - "sygnał się powtarza", gdy przechodzi co najmniej jeden test główny i drugi ma ten sam znak co Binance;
  - pomocniczo: Binance i OKX razem; Bybit w miejsce all_acc_ls (od 2021); korelacje. Model z prerejestracji się nie zmienia.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.market.positioning_multi && python -m src.risk.positioning_okx [--jobs 6]
Wynik: data/processed/risk/positioning_okx.json
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.divergence.index import _transform, layer_components, rolling_z
from src.risk.anatomy import forecasts, joint
from src.risk.long_eval import ETF, REF
from src.risk.model_variants import base
from src.risk.placebo import TAIL, _data, _losses
from src.risk.positioning import h4

OUT = os.path.join("data", "processed", "risk", "positioning_okx.json")
FULL, NONE, OKX = "Binance (obecny model)", "bez pozycji traderów", "OKX w miejsce Binance"


def index(comps: dict) -> pd.DataFrame:
    I = pd.DataFrame({k: z.mean(axis=1).where(z.notna().sum(axis=1) >= 2) for k, z in comps.items()})
    g = ["tlum", "wieloryby", "instytucje"]
    I["div_rozrzut"] = I[g].std(axis=1, ddof=0).where(I[g].notna().all(axis=1))
    return I


def main() -> None:
    from scipy.stats import norm
    from src.divergence.index import future_targets
    from src.regimes.evaluation import diebold_mariano
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    dates = pd.DatetimeIndex(panel["date"])
    M = pd.read_parquet("data/raw/market/positioning_multi.parquet").reindex(dates)
    zs = lambda x: rolling_z(_transform(np.exp(x).reset_index(drop=True), "log", panel["date"])).to_numpy()
    comps = layer_components(panel)
    w, t = comps["wieloryby"], comps["tlum"]
    Z = pd.DataFrame({"Binance": w["top_pos_ls"].to_numpy(), "OKX": zs(M["okx_top_pos"]), "OKX konta": zs(M["okx_top_acc"]), "Binance wszyscy": t["all_acc_ls"].to_numpy(), "OKX wszyscy": zs(M["okx_all_acc"]), "Bybit wszyscy": zs(M["bybit_acc"])}, index=dates)
    w0 = w.drop(columns="top_pos_ls")
    put = lambda s: comps | {"wieloryby": w0.assign(poz=s.to_numpy()) if s is not None else w0}
    cores = {FULL: index(comps), NONE: index(put(None)), OKX: index(put(Z["OKX"])), "Binance i OKX razem": index(put(Z[["Binance", "OKX"]].mean(axis=1))),
             "Bybit w miejsce wszystkich kont Binance": index(comps | {"tlum": t.assign(all_acc_ls=Z["Bybit wszyscy"].to_numpy())})}
    data = _data()
    X = data[0]
    CORE = list(V.CORE)
    B, *Ds = Parallel(n_jobs=a.jobs)([delayed(base)(data)] + [delayed(forecasts)(I.reindex(X.index)[CORE], CORE, data) for I in cores.values()])
    ref = {lv: s[REF].dropna() for lv, s in _losses(B).items()}
    first = Z["OKX"].first_valid_index()
    rows = []
    for per, start in (("dni z OKX", first + pd.Timedelta(days=1)), ("po ETF", ETF)):                  # data prognozy = dzień po dniu informacji
        J = {v: joint(d, ref, lambda i, s=start: i >= s) for v, d in zip(cores, Ds)}
        for v, j in J.items():
            for vs, b in ((REF, j[REF]), (NONE, J[NONE][TAIL])):
                if v != vs:
                    x = pd.concat([j[TAIL], b], axis=1, keys=["a", "b"]).dropna()
                    d = diebold_mariano(x["a"], x["b"])
                    rows.append({"wariant": v, "odniesienie": vs, "okres": per, "test": "główny H8" if (v, vs, per) == (OKX, NONE, "dni z OKX") else "", "n": len(x),
                                 "zmiana_pct": 100 * float(x["a"].mean() / x["b"].mean() - 1), "p_jednostronne": float(norm.cdf(d["DM"]))})
    F = future_targets(panel).set_index("date")
    H4 = [{"wariant": v, "od": f"{first:%Y-%m-%d}", "test": "główny H4" if v == OKX else "", **h4(I, F, first)} for v, I in cores.items()]
    zz = Z.loc[first:]
    pd.set_option("display.width", 200)
    print("z-score OKX od", first.date(), "| korelacje z-score\n", zz.corr().round(2).to_string(), "\nzmiany 7-dniowe\n", zz.diff(7).corr().round(2).to_string())
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print(pd.DataFrame(H4).round(3).to_string(index=False))
    json.dump({"tests": rows, "h4": H4, "od": f"{first:%Y-%m-%d}", "korelacje_z": zz.corr().to_dict(), "korelacje_zmian_7d": zz.diff(7).corr().to_dict()}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
