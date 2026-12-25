"""Ocena prognoz na żywo (src.live.forecast) na zrealizowanych zwrotach.

Bierze tylko prognozy zapisane przed upływem 3 godzin dnia prognozowanego (wpisy oznaczone "stale"
są pomijane) i tylko po sprawdzeniu łańcucha hashy. Dla prognoz jednodniowych:
  - odsetek przekroczeń VaR i test Kupca,
  - łączna strata VaR-ES (FZ0) i test Diebolda-Mariano względem HAR + rynek i symulacji historycznej,
  - QLIKE prognozy wariancji względem zmienności zrealizowanej z danych 5-minutowych,
  - wynik strategii o stałym ryzyku (koszt 10 pb od zmiany ekspozycji) vs kupuj i trzymaj.

Uruchomienie z katalogu głównego repo:
    python -m src.live.evaluate
Wynik: reports/live/evaluation.md
"""
from __future__ import annotations

import os

import numpy as np
import pandas as pd
from scipy.stats import chi2

from src.live.forecast import FORECASTS, PANEL, _ledger, verify

OUT_MD = os.path.join("reports", "live", "evaluation.md")
REF = "HAR + rynek"
COST = 0.001
# test główny z prerejestracji (thesis/raport/preregistracja_prognoz_na_zywo.md)
MAIN_MODEL = "HAR + rynek + warstwy, ogon zależny od niezgody"
MAIN_START, MAIN_END = "2026-12-23", "2027-05-31"
LEVELS = (0.01, 0.025, 0.05)
# osobny test H8 v2 (PREREJESTRACJA_H8v2.md); nie wpływa na test główny powyżej
V2, V2_REF = "H8 v2 (H8 + opcje, bez nastrojów w stresie)", "H8 v2: odniesienie bez nastrojów"
V2_START, V2_END = "2026-12-25", "2028-12-31"


def kupiec(hits: np.ndarray, level: float) -> float:
    n, x = len(hits), int(hits.sum())
    if n == 0:
        return float("nan")
    p = x / n
    ll0 = (n - x) * np.log(1 - level) + x * np.log(level)
    ll1 = (n - x) * np.log(1 - p) + x * np.log(p) if 0 < x < n else 0.0
    return float(chi2.sf(-2 * (ll0 - ll1), 1))


def main() -> None:
    from src.regimes.evaluation import diebold_mariano, fz0_loss, qlike

    if not os.path.exists(FORECASTS):
        print("Brak prognoz.")
        return
    ok = verify()
    good = {e["date"] for e in _ledger() if not e.get("stale")}
    F = pd.read_csv(FORECASTS, parse_dates=["date", "origin"])
    F = F[(F["h"] == 1) & F["date"].dt.strftime("%Y-%m-%d").isin(good)]
    p = pd.read_parquet(PANEL).set_index("date").sort_index()
    real = pd.DataFrame({"r": 100 * p["log_return"], "v": (100 * p["rv"]) ** 2})
    D = F.merge(real, left_on="date", right_index=True, how="inner").dropna(subset=["r"])
    lines = [f"# Prognozy na żywo - ocena ({pd.Timestamp.now():%Y-%m-%d})", "",
             f"Łańcuch hashy: {'OK' if ok else 'USZKODZONY'}; dni z oceną: {D['date'].nunique()} "
             f"({D['date'].min():%Y-%m-%d} – {D['date'].max():%Y-%m-%d})" if len(D) else "Brak dni z wynikiem.", ""]
    if len(D) == 0:
        open(OUT_MD, "w", encoding="utf-8").write("\n".join(lines))
        print("\n".join(lines))
        return
    rows = []
    for m, g in D.groupby("model"):
        g = g.set_index("date").sort_index()
        row = {"model": m, "dni": len(g)}
        for lv in (0.01, 0.025, 0.05):
            hits = (g["r"] <= g[f"VaR{lv:g}"]).to_numpy()
            row[f"przekr. {lv:.1%}"] = f"{hits.mean():.1%} (p {kupiec(hits, lv):.2f})"
            row[f"FZ0 {lv:.1%}"] = float(fz0_loss(g["r"], g[f"VaR{lv:g}"], g[f"ES{lv:g}"], lv).mean())
        row["QLIKE"] = float(qlike(g["v"], g["sigma"] ** 2).mean())
        w = g["weight_voltarget"]
        simple = np.expm1(g["r"] / 100)
        strat = w * simple - COST * w.diff().abs().fillna(w.iloc[0])
        row["strategia (skumul.)"] = f"{(np.prod(1 + strat) - 1):+.1%}"
        row["kupuj i trzymaj"] = f"{(np.prod(1 + simple) - 1):+.1%}"
        rows.append(row)
    T = pd.DataFrame(rows).set_index("model")
    lines += ["## Prognozy jednodniowe", "", T.to_markdown(floatfmt=".4f"), ""]
    lines += main_test(D, diebold_mariano, fz0_loss)
    lines += v2_test(D, diebold_mariano, fz0_loss)
    if REF in set(D["model"]) and D["date"].nunique() >= 20:
        lines += ["## Test Diebolda-Mariano na stracie FZ0 2,5% (ujemna zmiana = lepiej niż odniesienie)", ""]
        L = pd.DataFrame({m: fz0_loss(g.set_index("date")["r"], g.set_index("date")["VaR0.025"],
                                      g.set_index("date")["ES0.025"], 0.025) for m, g in D.groupby("model")})
        for base in (REF, "Symulacja historyczna (500 dni)"):
            if base not in L:
                continue
            for m in L.columns:
                J = L[[m, base]].dropna() if m != base else L.iloc[:0]        # parami: modele dopisane 24.12 mają mniej dni
                if len(J) >= 20:
                    dm = diebold_mariano(J[m], J[base])
                    lines.append(f"- {m} vs {base}: {100 * (J[m].mean() / J[base].mean() - 1):+.1f}% (p {dm['p']:.3f}, n = {len(J)})")
        lines.append("")
    else:
        lines += ["Testy porównawcze po zebraniu co najmniej 20 dni.", ""]
    os.makedirs(os.path.dirname(OUT_MD), exist_ok=True)
    open(OUT_MD, "w", encoding="utf-8").write("\n".join(lines))
    print("\n".join(lines))


def main_test(D: pd.DataFrame, diebold_mariano, fz0_loss) -> list[str]:
    """Test główny: łączna strata FZ0 (średnia 3 poziomów, każdy dzielony średnią stratą odniesienia),
    jednostronny DM (H1: model z warstwami ma niższą stratę), wpisy ważne z okresu oceny głównej."""
    W = D[(D["date"] >= MAIN_START) & (D["date"] <= MAIN_END)]
    out = [f"## Test główny (prerejestracja): {MAIN_MODEL} vs {REF}", "",
           f"Okres oceny głównej {MAIN_START} – {MAIN_END}; dni z wynikiem: {W['date'].nunique()}.", ""]
    if not {MAIN_MODEL, REF} <= set(W["model"]) or W["date"].nunique() < 20:
        return out + ["Test po zebraniu co najmniej 20 dni.", ""]
    g = {m: W[W["model"] == m].set_index("date").sort_index() for m in (MAIN_MODEL, REF)}
    L = {m: {lv: fz0_loss(x["r"], x[f"VaR{lv:g}"], x[f"ES{lv:g}"], lv) for lv in LEVELS} for m, x in g.items()}
    joint = {m: sum(L[m][lv] / L[REF][lv].mean() for lv in LEVELS) / len(LEVELS) for m in g}
    J = pd.DataFrame(joint).dropna()
    dm = diebold_mariano(J[MAIN_MODEL], J[REF])
    p_one = dm["p"] / 2 if dm["DM"] < 0 else 1 - dm["p"] / 2
    d = J[MAIN_MODEL] - J[REF]
    se = d.mean() / dm["DM"] if dm["DM"] else float("nan")
    if W["date"].max() < pd.Timestamp(MAIN_END):
        out += ["**PODGLĄD, NIE WYNIK.** Test główny liczymy raz, po zakończeniu okresu oceny (prerejestracja).", ""]
    return out + [f"- zmiana łącznej straty: {100 * (J[MAIN_MODEL].mean() / J[REF].mean() - 1):+.2f}% "
                  f"(95% CI: {100 * (d.mean() - 1.96 * abs(se)):+.2f}% … {100 * (d.mean() + 1.96 * abs(se)):+.2f}% straty odniesienia); "
                  f"DM = {dm['DM']:.2f}, p jednostronne = {p_one:.3f}, n = {len(J)}",
                  "- odniesienie z danych historycznych (po ETF-ach, 2024–2026): −2,1%", ""]



def v2_test(D: pd.DataFrame, diebold_mariano, fz0_loss) -> list[str]:
    """H8 v2 względem tej samej kombinacji bez nastrojów; ta sama strata i test co w teście głównym."""
    W = D[(D["date"] >= V2_START) & (D["date"] <= V2_END) & D["model"].isin([V2, V2_REF])]
    n = W.groupby("date")["model"].nunique()
    W = W[W["date"].isin(n[n == 2].index)]
    out = [f"## Test osobny: {V2}", "", f"Okres oceny do {V2_END}; dni z wynikiem: {W['date'].nunique()}.", ""]
    if W["date"].nunique() < 20:
        return out + ["Test po zebraniu co najmniej 20 dni.", ""]
    g = {m: W[W["model"] == m].set_index("date").sort_index() for m in (V2, V2_REF)}
    L = {m: {lv: fz0_loss(x["r"], x[f"VaR{lv:g}"], x[f"ES{lv:g}"], lv) for lv in LEVELS} for m, x in g.items()}
    J = pd.DataFrame({m: sum(L[m][lv] / L[V2_REF][lv].mean() for lv in LEVELS) / len(LEVELS) for m in g}).dropna()
    dm = diebold_mariano(J[V2], J[V2_REF])
    p_one = dm["p"] / 2 if dm["DM"] < 0 else 1 - dm["p"] / 2
    if W["date"].max() < pd.Timestamp(V2_END):
        out += ["**PODGLĄD, NIE WYNIK.** Test liczymy raz, po zakończeniu okresu oceny.", ""]
    return out + [f"- zmiana łącznej straty: {100 * (J[V2].mean() / J[V2_REF].mean() - 1):+.2f}%; DM = {dm['DM']:.2f}, p jednostronne = {p_one:.3f}, n = {len(J)}",
                  "- odniesienie z danych historycznych (po ETF-ach, 2024–2026): −1,7%", ""]


if __name__ == "__main__":
    main()
