"""H8 - rada ekspertów i samokorygujący się VaR: czy nastroje pomagają komuś, kto NIE wie z góry, kiedy działają.

Wynik H8 brzmi "warstwy pomagają po ETF-ach", ale podział na okresy znamy dopiero po fakcie. Tu decydent
codziennie ma prognozy wielu modeli i sam uczy się, któremu ufać - wyłącznie na stratach z przeszłości.

A. Rada (agregacja ekspertów online, Hedge z zapominaniem i fixed share; Herbster i Warmuth, 1998):
   waga modelu na dzień t rośnie, gdy jego zdyskontowana strata FZ0 do dnia t-1 była niska. Prognoza rady
   = średnia ważona VaR i ES. Dwie rady:
     - "bez tłumu": symulacja historyczna, GARCH-t, MS(2)-GARCH-t, HAR, HAR + rynek;
     - "z tłumem": te same modele + trzy z nastrojami grup (skala, ogon zależny od niezgody, rozrzut w reżimach).
   Każda grupa startuje z połową wagi. Tempo uczenia i zapominania wybiera się samo: na każdy dzień
   bierzemy ustawienie z siatki o najniższej dotychczasowej stracie rady (bez przyszłości).
   Modeli z Baa, uwagą i ML na wszystkich zmiennych nie ma, bo mieszają nastroje z innymi danymi.
B. Samokorekta (śledzenie kwantyla; Gibbs i Candes, 2021; Angelopoulos i in., 2023): VaR i ES mnożymy przez k_t,
   k_{t+1} = k_t + gamma * (przekroczenie_t - alfa). Po przekroczeniu ostrożniej, w spokoju powoli luźniej.
   Główna gamma = 0,05; 0,02 i 0,1 jako wrażliwość.

Ustalone przed obejrzeniem wyników (22.12.2026): test główny = rada z tłumem vs rada bez tłumu, łączna strata
FZ0 (jak src.risk.long_eval), cały okres 2021-2026 bez pierwszych 60 dni rozruchu, Diebold-Mariano dwustronny.
Podokresy opisowo. To analiza eksploracyjna, dodana po głównej ocenie H8.

ZMIANA PO OBEJRZENIU WYNIKÓW (22.12.2026): ten test okazał się nieuczciwy. Modele z tłumem to odmiany HAR + rynek
(dwa) i MS(2)-GARCH-t (jeden), więc sama ich obecność przesuwa wagę ku lepszej rodzinie modeli. Właściwa kontrola
to rada "z kopiami": ten sam skład i te same wagi startowe, ale zamiast modeli z nastrojami - ich odpowiedniki
bez nastrojów. Dopiero różnica rada z tłumem - rada z kopiami mierzy wartość nastrojów. Oba testy są raportowane.

Uruchomienie z katalogu głównego repo:
    python -m src.risk.council
Wynik: data/processed/risk/council.parquet (prognozy), council_weights.parquet, council.json (testy)
"""
from __future__ import annotations

import itertools
import json
import os
import warnings

import numpy as np
import pandas as pd

from src.regimes.evaluation import diebold_mariano, fz0_loss, kupiec
from src.risk.long_eval import ETF, LEVELS, REF, TEST, VAR_ES

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
PLAIN = ["Symulacja historyczna (500 dni)", "GARCH-t", "MS(2)-GARCH-t", "HAR", REF]
CROWD = ["HAR + rynek + warstwy", "HAR + rynek + warstwy, ogon zależny od niezgody", "MS(2)-GARCH-t + rozrzut (TVTP)"]
TAIL = CROWD[1]
ETAS, DECAYS = (0.1, 0.3, 1.0, 3.0), (0.97, 0.99, 0.997)
SHARE, WARMUP, GAMMA = 0.01, 60, 0.05
TWINS = {CROWD[0]: REF, CROWD[1]: REF, CROWD[2]: "MS(2)-GARCH-t"}             # odpowiednik bez nastrojów
NAMES = {"plain": "Rada bez tłumu", "crowd": "Rada z tłumem", "twin": "Rada z kopiami"}


def load() -> tuple[pd.Series, dict, dict]:
    D = pd.read_parquet(VAR_ES)
    D = D[D["model"].isin(PLAIN + CROWD)]
    cols = [f"{k}{lv:g}" for k in ("VaR", "ES") for lv in LEVELS]
    W = D.pivot(index="date", columns="model", values=cols).dropna()
    r = D.groupby("date")["r"].first().reindex(W.index)
    return r, {lv: W[f"VaR{lv:g}"] for lv in LEVELS}, {lv: W[f"ES{lv:g}"] for lv in LEVELS}


def losses(r, V, E) -> dict[float, pd.DataFrame]:
    return {lv: pd.DataFrame({m: fz0_loss(r, V[lv][m], E[lv][m], lv) for m in V[lv]}) for lv in LEVELS}


def hedge(J: np.ndarray, prior: np.ndarray, eta: float, decay: float) -> np.ndarray:
    """Wagi na dzień t z łącznych strat do t-1. J: dni x eksperci."""
    n, K = J.shape
    W, logw = np.empty((n, K)), np.log(prior)
    for t in range(n):
        w = np.exp(logw - logw.max())
        w = (1 - SHARE) * w / w.sum() + SHARE * prior
        W[t] = w
        logw = decay * np.log(w) + (1 - decay) * np.log(prior) - eta * (J[t] - J[t].min())
    return W


def council(r, V, E, experts: list[str], prior: np.ndarray, scale: pd.DataFrame):
    """Prognozy rady; konfiguracja (eta, decay) na dzień t = najlepsza średnia strata rady do t-1."""
    L = losses(r, {lv: V[lv][experts] for lv in LEVELS}, {lv: E[lv][experts] for lv in LEVELS})
    J = sum(L[lv].div(scale[lv], axis=0) for lv in LEVELS).to_numpy() / len(LEVELS)
    grid = list(itertools.product(ETAS, DECAYS))
    WW = np.stack([hedge(J, prior, *g) for g in grid])                       # konfiguracje x dni x eksperci
    comb = lambda P: {lv: np.einsum("gtk,tk->gt", WW, P[lv][experts].to_numpy()) for lv in LEVELS}
    CV, CE = comb(V), comb(E)
    CJ = sum(np.stack([fz0_loss(r, pd.Series(CV[lv][g], r.index), pd.Series(CE[lv][g], r.index), lv) / scale[lv]
                       for g in range(len(grid))]) for lv in LEVELS)
    past = np.hstack([np.zeros((len(grid), 1)), np.cumsum(CJ, axis=1)[:, :-1]])
    best = past.argmin(axis=0)
    t = np.arange(len(r))
    return ({lv: pd.Series(CV[lv][best, t], r.index) for lv in LEVELS}, {lv: pd.Series(CE[lv][best, t], r.index) for lv in LEVELS},
            pd.DataFrame(WW[best, t], r.index, experts), [grid[b] for b in best])


def conformal(r, v: dict, e: dict, gamma: float) -> tuple[dict, dict]:
    """Mnożnik k_t osobno dla poziomu; na końcu porządek poziomów (VaR 1% nie łagodniejszy niż 2,5% i 5%)."""
    KV, KE = {}, {}
    rr = r.to_numpy()
    for lv in LEVELS:
        k, ks = 1.0, np.empty(len(rr))
        vv = v[lv].to_numpy()
        for t in range(len(rr)):
            ks[t] = k
            k = max(0.2, k + gamma * (float(rr[t] <= k * vv[t]) - lv))
        KV[lv], KE[lv] = ks * vv, ks * e[lv].to_numpy()
    sv = np.sort(np.column_stack([KV[lv] for lv in LEVELS]), axis=1)
    se = np.sort(np.column_stack([KE[lv] for lv in LEVELS]), axis=1)
    return ({lv: pd.Series(sv[:, i], r.index) for i, lv in enumerate(LEVELS)},
            {lv: pd.Series(se[:, i], r.index) for i, lv in enumerate(LEVELS)})


def level_scale(base: dict) -> pd.DataFrame:
    """Skala poziomów bez przyszłości: średnia strata HAR + rynek do t-1 (na start 1)."""
    return pd.DataFrame({lv: base[lv][REF].expanding().mean().shift(1).fillna(1.0).clip(lower=0.1) for lv in LEVELS})


def crowd_vs_twins(r, V, E, Vc: dict, Ec: dict) -> dict:
    """Do testu placebo (src.risk.placebo): rada z dwoma modelami HAR + rynek z nastrojami (Vc, Ec; mogą być
    nastroje przesunięte w czasie) vs ta sama rada z kopiami HAR + rynek. Bez TVTP (zbyt długie uczenie)."""
    crowd = CROWD[:2]
    prior = np.r_[np.full(len(PLAIN), 0.5 / len(PLAIN)), np.full(2, 0.25)]
    scale = level_scale(losses(r, {lv: V[lv][[REF]] for lv in LEVELS}, {lv: E[lv][[REF]] for lv in LEVELS}))
    J = {}
    for key, v2, e2 in [("crowd", Vc, Ec), ("twin", *({lv: pd.DataFrame({c: P[lv][REF] for c in crowd}) for lv in LEVELS} for P in (V, E)))]:
        v, e, _, _ = council(r, {lv: V[lv][PLAIN].join(v2[lv][crowd]) for lv in LEVELS},
                             {lv: E[lv][PLAIN].join(e2[lv][crowd]) for lv in LEVELS}, PLAIN + crowd, prior, scale)
        J[key] = {lv: fz0_loss(r, v[lv], e[lv], lv).iloc[WARMUP:] for lv in LEVELS}
    ref = {lv: fz0_loss(r, V[lv][REF], E[lv][REF], lv).iloc[WARMUP:].mean() for lv in LEVELS}
    j = pd.DataFrame({k: sum(L[lv] / ref[lv] for lv in LEVELS) for k, L in J.items()})
    pct = lambda d: 100 * (d["crowd"].mean() / d["twin"].mean() - 1)
    return {"rada_cały": pct(j), "rada_przed": pct(j[j.index < ETF]), "rada_po": pct(j[j.index >= ETF]), "rada_test": pct(j[j.index >= TEST])}


def main() -> None:
    r, V, E = load()
    base = losses(r, V, E)
    scale = level_scale(base)
    prior_c = np.r_[np.full(len(PLAIN), 0.5 / len(PLAIN)), np.full(len(CROWD), 0.5 / len(CROWD))]
    F = {}
    v, e, _, _ = council(r, V, E, PLAIN, np.full(len(PLAIN), 1 / len(PLAIN)), scale)
    F[NAMES["plain"]] = (v, e)
    v, e, W, cfg = council(r, V, E, PLAIN + CROWD, prior_c, scale)
    F[NAMES["crowd"]] = (v, e)
    twin = lambda P: {lv: P[lv][PLAIN].join(pd.DataFrame({c: P[lv][b] for c, b in TWINS.items()})) for lv in LEVELS}
    v, e, _, _ = council(r, twin(V), twin(E), PLAIN + CROWD, prior_c, scale)
    F[NAMES["twin"]] = (v, e)
    for m, lab in [(PLAIN, "Średnia bez tłumu"), (PLAIN + CROWD, "Średnia z tłumem")]:      # punkt odniesienia: równe wagi
        F[lab] = tuple({lv: P[lv][m].mean(axis=1) for lv in LEVELS} for P in (V, E))
    F["Średnia z kopiami"] = tuple({lv: twin(P)[lv].mean(axis=1) for lv in LEVELS} for P in (V, E))
    for m in (REF, TAIL, "Symulacja historyczna (500 dni)"):
        F[m] = tuple({lv: P[lv][m] for lv in LEVELS} for P in (V, E))
    for m in (REF, TAIL, NAMES["plain"], NAMES["crowd"]):
        for g in (GAMMA, 0.02, 0.1):
            F[m + " + samokorekta" + ("" if g == GAMMA else f" (γ={g:g})")] = conformal(r, *F[m], g)

    use = r.index[WARMUP:]
    L = {lv: pd.DataFrame({m: fz0_loss(r, f[0][lv], f[1][lv], lv) for m, f in F.items()}).loc[use] for lv in LEVELS}
    J = sum(L[lv] / L[lv][REF].mean() for lv in LEVELS) / len(LEVELS)
    periods = {"2021–2026": J.index >= use[0], "przed ETF": J.index < ETF, "po ETF": J.index >= ETF, "test 2025–2026": J.index >= TEST}
    base_of = {m: m.split(" + samokorekta")[0] for m in F if "samokorekta" in m}
    pairs = [(NAMES["crowd"], NAMES["twin"]), (NAMES["crowd"], NAMES["plain"]), (NAMES["twin"], NAMES["plain"]),
             ("Średnia z tłumem", "Średnia z kopiami"), ("Średnia z tłumem", "Średnia bez tłumu"), (NAMES["crowd"], REF), (NAMES["plain"], REF),
             (NAMES["crowd"], TAIL), (TAIL, REF)] + [(m, b) for m, b in base_of.items()] + [(NAMES["crowd"] + " + samokorekta", REF)]
    tests = []
    for a, b in pairs:
        for pn, mask in periods.items():
            x = J[mask]
            dm = diebold_mariano(x[a], x[b])
            tests.append({"model": a, "odniesienie": b, "okres": pn, "n": len(x), "zmiana_pct": 100 * (x[a].mean() / x[b].mean() - 1),
                          "t": dm["DM"], "p": dm["p"]})
    cover = []
    for m, f in F.items():
        for pn, mask in periods.items():
            for lv in LEVELS:
                h = (r.loc[use][mask] <= f[0][lv].loc[use][mask]).to_numpy()
                cover.append({"model": m, "okres": pn, "poziom": lv, "przekroczenia_pct": 100 * h.mean(), "p_kupiec": kupiec(h, lv)})
    out = pd.concat([pd.DataFrame({"date": r.index, "model": m, "r": r.to_numpy(),
                                   **{f"VaR{lv:g}": f[0][lv].to_numpy() for lv in LEVELS},
                                   **{f"ES{lv:g}": f[1][lv].to_numpy() for lv in LEVELS}}) for m, f in F.items()])
    out.to_parquet(os.path.join(OUT, "council.parquet"), index=False)
    W.reset_index().to_parquet(os.path.join(OUT, "council_weights.parquet"), index=False)
    json.dump({"tests": tests, "coverage": cover, "warmup": WARMUP, "config_last": cfg[-1],
               "crowd_weight": {pn: float(W.loc[use][mask][CROWD].sum(axis=1).mean()) for pn, mask in periods.items()}},
              open(os.path.join(OUT, "council.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)

    pd.set_option("display.width", 220)
    T = pd.DataFrame(tests)
    print(T[~T["model"].str.contains("γ")].round(3).to_string(index=False))
    C = pd.DataFrame(cover)
    print(C[C["okres"].isin(["2021–2026", "po ETF"]) & ~C["model"].str.contains("γ")]
          .pivot(index="model", columns=["okres", "poziom"], values="przekroczenia_pct").round(2).to_string())
    print("średnia waga modeli z tłumem:", {pn: round(float(W.loc[use][mask][CROWD].sum(axis=1).mean()), 3) for pn, mask in periods.items()})
    print("wagi wg roku:\n", W.loc[use].groupby(use.year).mean().round(2).T.to_string())


if __name__ == "__main__":
    main()
