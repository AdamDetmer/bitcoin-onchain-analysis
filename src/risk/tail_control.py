"""H8 - kontrola: czy ogon musi zależeć od NASTROJÓW, czy wystarczy, że zależy od rynku.

W głównej ocenie H8 model z ogonem zależnym od niezgody porównujemy z HAR + rynek, który ma STAŁY kształt ogona.
Las na standaryzowanych zwrotach (src.risk.literature) pokazał, że zmienny ogon oparty na samych zmiennych
rynkowych też poprawia prognozy. Uczciwy punkt odniesienia to więc zmienny ogon bez nastrojów.

Układ: skala zawsze z HAR + rynek; kwantyl standaryzowanego zwrotu (ta sama regresja kwantylowa i te same
ograniczenia co w src.risk.var_es) zależy od: niczego / 4 zmiennych rynkowych / 4 warstw / obu zestawów.
Zmienne rynkowe wybrane z góry, tyle samo co warstw: har_d, iv_dvol, vix, ret_neg.

USTALONE PRZED URUCHOMIENIEM (22.12.2026), po obejrzeniu wyników src.risk.literature:
  - test główny: ogon "rynek + nastroje" vs ogon "rynek", łączna strata FZ0, po 11.01.2024, Diebold-Mariano
    jednostronny, próg 5% (= co nastroje wnoszą ponad zmienny ogon z rynku);
  - pomocniczo: "nastroje" vs "rynek", model H8 vs ogon "rynek" i vs las na z, te same okresy co zawsze;
  - bez zmiany listy zmiennych po obejrzeniu wyników. Analiza eksploracyjna.

Uruchomienie z katalogu głównego repo (po src.risk.literature):
    python -m src.risk.tail_control [--jobs 6]
Wynik: data/processed/risk/tail_control.parquet, tail_control.json
"""
from __future__ import annotations

import argparse
import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.risk.literature import data, joint
from src.risk.long_eval import ETF, LEVELS, REF, TEST, VAR_ES
from src.risk.var_es import CORE, _rows, _tail_quantiles

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
MARKET = ["har_d", "iv_dvol", "vix", "ret_neg"]
TAILS = {"ogon: rynek": MARKET, "ogon: nastroje": CORE, "ogon: rynek + nastroje": MARKET + CORE}
H8, FOREST = "HAR + rynek + warstwy, ogon zależny od niezgody", "Las na z"


def step(X, groups, y1, rn, R, Rn) -> list[pd.DataFrame]:
    from src.forecast.models import OLS
    idx = X.index
    train = np.asarray(idx <= R - pd.Timedelta(days=2))
    seg = np.asarray((idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2)))
    ok = train & y1.notna().to_numpy()
    m = OLS(groups["har"] + groups["rynek"]).fit(X[ok], y1[ok].to_numpy())
    s = np.sqrt(m.predict_var(X))
    z = rn.to_numpy() / s
    keep = train & np.isfinite(z)
    ratio = {lv: z[keep][z[keep] <= np.quantile(z[keep], lv)].mean() / np.quantile(z[keep], lv) for lv in LEVELS}
    out = []
    for name, cols in TAILS.items():
        F = ((X[cols] - X.loc[train, cols].mean()) / X.loc[train, cols].std()).fillna(0).to_numpy()
        Q, E = _tail_quantiles(F[keep], z[keep], F[seg], ratio)
        out.append(_rows(idx[seg] + pd.Timedelta(days=1), name, rn[seg].to_numpy(), s[seg],
                         {lv: s[seg] * Q[lv] for lv in LEVELS}, {lv: s[seg] * E[lv] for lv in LEVELS}))
    return out


def main() -> None:
    from scipy.stats import norm
    from src.regimes.evaluation import diebold_mariano, kupiec
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    X, groups, y1, _, rn, _, refits, ends = data()
    parts = Parallel(n_jobs=a.jobs)(delayed(step)(X, groups, y1, rn, R, Rn) for R, Rn in zip(refits, ends))
    D = pd.concat([f for p in parts for f in p], ignore_index=True).dropna(subset=["r"])
    D.to_parquet(os.path.join(OUT, "tail_control.parquet"), index=False)
    old = pd.read_parquet(VAR_ES)
    lit = pd.read_parquet(os.path.join(OUT, "literature.parquet"))
    J = joint(pd.concat([D, old[old["model"].isin([REF, H8])], lit[lit["model"] == FOREST]], ignore_index=True))
    both, mkt, crowd = "ogon: rynek + nastroje", "ogon: rynek", "ogon: nastroje"
    pairs = [(both, mkt), (crowd, mkt), (H8, mkt), (H8, FOREST), (mkt, REF), (crowd, REF), (both, REF), (H8, REF), (H8, both)]
    rows = []
    for pn, mask in {"po ETF": J.index >= ETF, "2021–2026": np.ones(len(J), bool), "przed ETF": J.index < ETF, "test 2025–2026": J.index >= TEST}.items():
        x = J[mask]
        for m, b in pairs:
            t = diebold_mariano(x[m], x[b])
            rows.append({"okres": pn, "model": m, "odniesienie": b, "n": len(x), "zmiana_pct": 100 * (x[m].mean() / x[b].mean() - 1),
                         "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    cover = [{"model": m, "poziom": lv, "przekroczenia_pct": 100 * (g["r"] <= g[f"VaR{lv:g}"]).mean(),
              "p_kupiec": kupiec((g["r"] <= g[f"VaR{lv:g}"]).to_numpy(), lv)} for m, g in D.groupby("model") for lv in LEVELS]
    json.dump({"tests": rows, "coverage": cover, "market": MARKET}, open(os.path.join(OUT, "tail_control.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 200)
    print(pd.DataFrame(rows).round(4).to_string(index=False))
    print(pd.DataFrame(cover).round(3).to_string(index=False))


if __name__ == "__main__":
    main()
