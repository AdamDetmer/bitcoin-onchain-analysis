"""H8 w dniach stresu i brakujący rywal EVT (pomysły IV-11, 13, 14, 15 i 17). Wszystko z gotowych prognoz var_es.parquet.

  EVT (IV-11; McNeil i Frey, 2000): strata standaryzowana sigmą modelu, ogon uogólnionego rozkładu Pareto powyżej 90. percentyla, dopasowany co
      dzień do przeszłych dni (co najmniej 500). Dwie wersje: sigma z GARCH-t (klasyczna) i sigma z HAR + rynek.
  Bezpiecznik (IV-14): w dniach stresu (DVOL z dnia t powyżej 80. percentyla własnej historii) H8 oddaje stały ogon, czyli prognozę
      "HAR + rynek + warstwy"; w pozostałe dni bez zmian.
  Kombinacja (IV-13; za Raftery i in., 2010): waga H8 i HAR + rynek zależy od zdyskontowanych przeszłych strat (zapominanie 0,99).
      Wersja ze stanem liczy straty osobno dla stresu i spokoju.
  Bootstrap epizodów (IV-15): dni stresu grupujemy w epizody (przerwa do 10 dni = ten sam epizod) i losujemy całe epizody.
  CORP (IV-17; Dimitriadis, Gneiting i Jordan, 2021): strata kwantylowa VaR = niepewność + błąd kalibracji - dyskryminacja; prognozę
      przekalibrowuje izotoniczna regresja kwantylowa. Dotyczy VaR, nie ES.

USTALONE PRZED URUCHOMIENIEM (24.12.2026), łączna strata FZ0, DM jednostronny, p < 0,05:
  - EVT: H8 vs EVT-GARCH po 11.01.2024; pomocniczo EVT-HAR vs HAR + rynek i H8 vs EVT-HAR;
  - bezpiecznik: H8 z bezpiecznikiem vs HAR + rynek na całym okresie 2021-2026 (tam H8 nie ma przewagi); pomocniczo vs H8;
  - kombinacja: wersja bez stanu vs HAR + rynek, 2021-2026; pomocniczo vs średnia pół na pół i wersja ze stanem;
  - epizody: 95% przedział zmiany straty H8 w stresie; H8 "szkodzi w stresie" tylko, gdy cały przedział jest powyżej zera;
  - CORP: po 11.01.2024, średnia z trzech poziomów, bootstrap blokowy (10 dni, 500 losowań): przewaga H8 to "lepsze rozróżnianie dni",
    gdy 95% przedział różnicy dyskryminacji jest w całości powyżej zera.
Model z prerejestracji się nie zmienia, niezależnie od wyniku.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.risk.stress_models
Wynik: data/processed/risk/stress_models.json
"""
from __future__ import annotations

import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.stats import genpareto, norm

from src.risk.anatomy import PERIODS
from src.risk.long_eval import LEVELS, REF, VAR_ES, stress_flags
from src.risk.placebo import SCALE, TAIL, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk", "stress_models.json")
KEYS = [f"{m}{lv:g}" for m in ("VaR", "ES") for lv in LEVELS]
EVT_G, EVT_H = "EVT-GARCH", "EVT-HAR + rynek"
SAFE, DMA, DMA_S, HALF = "H8 z bezpiecznikiem", "kombinacja", "kombinacja ze stanem", "średnia pół na pół"


def evt(g: pd.DataFrame, name: str, min_n: int = 500) -> pd.DataFrame:
    """GPD na przeszłych standaryzowanych stratach; prognoza na dzień i używa tylko dni 0..i-1."""
    z = (-g["r"] / g["sigma"]).to_numpy()
    s, rows = g["sigma"].to_numpy(), []
    for i in range(min_n, len(z)):
        x = z[:i]
        u = np.quantile(x, 0.9)
        e = x[x > u] - u
        xi, _, b = genpareto.fit(e, floc=0)
        xi = min(max(xi, 1e-6), 0.9)
        q = {lv: u + b / xi * ((lv * len(x) / len(e)) ** (-xi) - 1) for lv in LEVELS}
        rows.append([-s[i] * q[lv] for lv in LEVELS] + [-s[i] * (q[lv] + b - xi * u) / (1 - xi) for lv in LEVELS])
    return pd.DataFrame(rows, index=g.index[min_n:], columns=KEYS).assign(model=name, r=g["r"].iloc[min_n:], sigma=g["sigma"].iloc[min_n:])


def weights(la: np.ndarray, lb: np.ndarray, state: np.ndarray | None, lam: float = 0.99) -> np.ndarray:
    """Waga modelu a na dzień i z różnicy strat z dni 0..i-1 (osobno w każdym stanie, jeśli podany)."""
    acc, w = {0: 0.0, 1: 0.0}, np.empty(len(la))
    for i in range(len(la)):
        k = 0 if state is None else int(state[i])
        w[i] = 1 / (1 + np.exp(np.clip(acc[k], -30, 30)))
        acc[k] = lam * acc[k] + (la[i] - lb[i])
    return w


def iso_quantile(f: np.ndarray, y: np.ndarray, lv: float) -> np.ndarray:
    """Izotoniczna regresja kwantylowa y na f (PAV: bloki łączone, gdy kwantyle maleją)."""
    o = np.argsort(f, kind="stable")
    B = []
    for v in y[o]:
        B.append([[v], v])
        while len(B) > 1 and B[-2][1] > B[-1][1]:
            b = B.pop()
            B[-1][0] += b[0]
            B[-1][1] = np.quantile(B[-1][0], lv, method="inverted_cdf")
    out = np.empty(len(y))
    out[o] = np.concatenate([np.full(len(b[0]), b[1]) for b in B])
    return out


def corp(y: np.ndarray, F: dict[str, np.ndarray]) -> dict:
    """Błąd kalibracji i dyskryminacja (w % straty HAR + rynek), średnia z poziomów."""
    tick = lambda q, lv: float(((lv - (y < q)) * (y - q)).mean())
    res = {}
    for m, f in F.items():
        mcb = dsc = 0.0
        for j, lv in enumerate(LEVELS):
            base = tick(F[REF][:, j], lv)
            c, unc = tick(iso_quantile(f[:, j], y, lv), lv), tick(np.full(len(y), np.quantile(y, lv, method="inverted_cdf")), lv)
            mcb += 100 * (tick(f[:, j], lv) - c) / base / len(LEVELS)
            dsc += 100 * (unc - c) / base / len(LEVELS)
        res[m] = (mcb, dsc)
    return {"d_kalibracja": res[TAIL][0] - res[REF][0], "d_dyskryminacja": res[TAIL][1] - res[REF][1], "poziomy": res}


def _boot(seed: int, y, F, block: int = 10) -> tuple[float, float]:
    rng, n = np.random.default_rng(seed), len(y)
    i = np.concatenate([(s + np.arange(block)) % n for s in rng.integers(0, n, n // block + 1)])[:n]
    c = corp(y[i], {m: f[i] for m, f in F.items()})
    return c["d_kalibracja"], c["d_dyskryminacja"]


def main() -> None:
    from src.regimes.evaluation import diebold_mariano, kupiec
    D = pd.read_parquet(VAR_ES)
    G = {m: g.set_index("date").sort_index() for m, g in D[D["model"].isin([REF, SCALE, TAIL, "GARCH-t"])].groupby("model")}
    idx = G[REF].index.intersection(G[TAIL].index)
    info = stress_flags(idx - pd.Timedelta(days=1))                        # DVOL znany w chwili prognozy (dzień t dla prognozy na t+1)
    info.index = idx
    extra = Parallel(n_jobs=2)(delayed(evt)(G[m], n) for m, n in (("GARCH-t", EVT_G), (REF, EVT_H)))
    safe = G[TAIL].loc[idx].copy()
    safe.loc[info, KEYS] = G[SCALE].reindex(idx).loc[info, KEYS]
    extra.append(safe.assign(model=SAFE))
    L0 = {lv: x[[REF, TAIL]].dropna() for lv, x in _losses(pd.concat([G[REF].reset_index(), G[TAIL].reset_index()])).items()}
    past = {lv: x[REF].abs().expanding(min_periods=1).mean() for lv, x in L0.items()}      # skala poziomów tylko z przeszłości
    J0 = pd.DataFrame({m: sum(L0[lv][m] / past[lv] for lv in LEVELS) / len(LEVELS) for m in (REF, TAIL)})
    W = {DMA: weights(J0[TAIL].to_numpy(), J0[REF].to_numpy(), None), HALF: np.full(len(J0), 0.5),
         DMA_S: weights(J0[TAIL].to_numpy(), J0[REF].to_numpy(), info.reindex(J0.index).to_numpy())}
    for name, w in W.items():
        c = G[TAIL].loc[J0.index, KEYS].mul(w, axis=0) + G[REF].loc[J0.index, KEYS].mul(1 - w, axis=0)
        extra.append(c.assign(model=name, r=G[REF]["r"], sigma=np.nan))
    A = pd.concat([D[D["model"].isin(G)]] + [e.rename_axis("date").reset_index() for e in extra], ignore_index=True).dropna(subset=["r"] + KEYS)
    L = _losses(A)
    pairs = [("główny EVT", "po ETF", TAIL, EVT_G), ("", "po ETF", EVT_G, "GARCH-t"), ("", "po ETF", EVT_H, REF), ("", "po ETF", TAIL, EVT_H),
             ("główny bezpiecznik", "2021–2026", SAFE, REF), ("", "2021–2026", SAFE, TAIL), ("", "po ETF", SAFE, REF), ("", "przed ETF", SAFE, REF), ("", "2021–2026", TAIL, REF),
             ("główny kombinacja", "2021–2026", DMA, REF), ("", "2021–2026", DMA_S, REF), ("", "2021–2026", HALF, REF), ("", "2021–2026", DMA, HALF), ("", "2021–2026", DMA_S, HALF),
             ("", "po ETF", DMA, REF), ("", "po ETF", DMA_S, REF), ("", "przed ETF", DMA, REF), ("", "przed ETF", DMA_S, REF)]
    rows = []
    for kind, per, m, b in pairs:
        x = {lv: l[[m, b]].dropna() for lv, l in L.items()}
        j = sum(l[PERIODS[per](l.index)] / l[PERIODS[per](l.index)][b].mean() for l in x.values()) / len(LEVELS)
        t = diebold_mariano(j[m], j[b])
        rows.append({"okres": per, "test": kind, "model": m, "odniesienie": b, "n": len(j), "zmiana_pct": 100 * (j[m].mean() - 1), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    # przekroczenia
    cov = [{"model": m, "poziom": lv, "przekroczenia_pct": 100 * float(h.mean()), "p_kupiec": kupiec(h.to_numpy(), lv)}
           for m in (EVT_G, EVT_H, REF, TAIL, SAFE) for g in [A[(A["model"] == m) & (A["date"] >= "2024-01-11")]] for lv in LEVELS for h in [g["r"] <= g[f"VaR{lv:g}"]]]
    # epizody stresu: stan w dniu prognozowanym, jak w src.risk.eval_tools
    st = stress_flags(idx)
    j = sum(L0[lv] / L0[lv][REF].mean() for lv in LEVELS) / len(LEVELS)
    d = (100 * (j[TAIL] - j[REF]))[st.reindex(j.index).fillna(False).astype(bool)]
    ep = (d.index.to_series().diff().dt.days > 10).cumsum().to_numpy()
    S, N = np.array([d[ep == k].sum() for k in np.unique(ep)]), np.array([(ep == k).sum() for k in np.unique(ep)])
    pick = np.random.default_rng(0).integers(0, len(S), (20000, len(S)))
    bs = S[pick].sum(1) / N[pick].sum(1)
    epi = {"dni": len(d), "epizody": len(S), "zmiana_pkt": float(d.mean()), "ci95": [float(q) for q in np.quantile(bs, [0.025, 0.975])], "p_dwustronne": float(2 * min((bs <= 0).mean(), (bs >= 0).mean())),
           "lista": [{"od": f"{d.index[ep == k][0]:%Y-%m-%d}", "do": f"{d.index[ep == k][-1]:%Y-%m-%d}", "dni": int(n), "srednia": float(s / n)} for k, s, n in zip(np.unique(ep), S, N)]}
    # CORP
    q = G[REF].index[(G[REF].index >= "2024-01-11")].intersection(G[TAIL].index)
    y, F = G[REF].loc[q, "r"].to_numpy(), {m: G[m].loc[q, [f"VaR{lv:g}" for lv in LEVELS]].to_numpy() for m in (REF, TAIL)}
    c = corp(y, F)
    B = np.array(Parallel(n_jobs=4)(delayed(_boot)(s, y, F) for s in range(500)))
    c |= {"ci_kalibracja": [float(v) for v in np.quantile(B[:, 0], [.025, .975])], "ci_dyskryminacja": [float(v) for v in np.quantile(B[:, 1], [.025, .975])]}
    pd.set_option("display.width", 200)
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print(pd.DataFrame(cov).pivot(index="model", columns="poziom", values="przekroczenia_pct").round(2).to_string())
    print(json.dumps({k: v for k, v in epi.items() if k != "lista"}, ensure_ascii=False)); print(pd.DataFrame(epi["lista"]).round(2).to_string(index=False)); print(json.dumps(c, ensure_ascii=False))
    print("dni ze zmienionym ogonem (bezpiecznik):", int(info.sum()), "| średnia waga H8 w kombinacji po ETF:", round(float(pd.Series(W[DMA], J0.index).loc["2024-01-11":].mean()), 2))
    json.dump({"tests": rows, "coverage": cov, "epizody": epi, "corp": c}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
