"""Kiedy i jakim mechanizmem H8 wygrywa z HAR + rynek (pomysły VI-6 i VI-7).

OPIS istniejącego wyniku, a nie nowy test: bez wartości p, nie trafia do rejestru testów. Nie zmienia modelu ani prerejestracji.
Reguły zapisane przed uruchomieniem (30.12.2026). Przewaga dnia = łączna strata FZ0 (HAR + rynek minus H8) w % średniej straty HAR + rynek
w danym okresie; plus = H8 lepsza. Okresy: po 11.01.2024 i przed (01.2021 - 10.01.2024).

  A. Mechanizm. Dni dzielimy według dwóch pytań: czy H8 dała ostrzejszy VaR 2,5% niż HAR + rynek i czy był to dzień dużej straty (zwrot poniżej
     VaR 5% modelu HAR + rynek). Cztery pola, w każdym liczba dni i wkład do przewagi (wkłady sumują się do wyniku).
     "Ostrzega", gdy większość dodatniego wkładu daje pole ostrzejszy VaR + duża strata; "odpuszcza", gdy pole łagodniejszy VaR + zwykły dzień.
  B. Osuwanie czy skok (VI-6). Skupienie dnia = udział największej świecy 5-minutowej w sumie kwadratów zwrotów dnia (Binance). Dni dużej straty
     dzielimy medianą skupienia na "osuwanie" i "skok". Porównujemy średnią przewagę i medianę VaR obu modeli.
  C. Czy da się z góry wskazać dobre dni (VI-7). Dziesięć zmiennych znanych dzień wcześniej: prognoza zmienności, DVOL, percentyl DVOL z roku, VIX, funding,
     skośność opcji, zwrot z 30 dni, odległość od szczytu wszech czasów, niezgoda, Fear & Greed; do tego weekend.
     C1: średnia przewaga w tercylach (progi z całej próby 2021-2026), osobno przed i po ETF-ach. "Powtarza się", gdy różnica górny minus dolny
         tercyl ma ten sam znak w obu okresach i w każdym przekracza 3 pkt.
     C2: drzewo głębokości 2 (najmniejszy liść 100 dni) uczone na jednym okresie i sprawdzone na drugim, w obie strony, oraz na pięciu kolejnych
         blokach po ETF-ach (uczenie na pozostałych czterech, 10 dni przerwy). Miara: średnia przewaga w dniach, w których drzewo każe użyć H8,
         minus średnia w pozostałych. "Da się wskazać", gdy jest dodatnia we wszystkich trzech sprawdzeniach.

Uruchomienie z katalogu głównego repo (CPU, ok. 15 s):
    python -m src.risk.when_wins
Wynik: data/processed/risk/when_wins.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from sklearn.tree import DecisionTreeRegressor, export_text

from src.divergence.index import build_index
from src.risk.long_eval import LEVELS, REF, VAR_ES
from src.risk.placebo import TAIL
from src.regimes.evaluation import fz0_loss

ETF = pd.Timestamp("2024-01-11")
OUT = os.path.join("data", "processed", "risk", "when_wins.json")
NAMES = {"sigma": "prognoza zmienności", "dvol": "DVOL", "dvol_pct": "DVOL na tle roku", "vix": "VIX", "funding": "funding", "skew": "skośność opcji", "ret30": "zwrot z 30 dni",
         "ath": "odległość od szczytu", "niezgoda": "niezgoda grup", "fng": "Fear & Greed", "weekend": "weekend"}


def frame() -> pd.DataFrame:
    V = pd.read_parquet(VAR_ES)
    A, B = (V[V["model"] == m].set_index("date").sort_index() for m in (TAIL, REF))
    ix = A.index.intersection(B.index)
    A, B = A.loc[ix], B.loc[ix]
    D = pd.DataFrame({"r": B["r"], "var_h8": A["VaR0.025"], "var_ref": B["VaR0.025"], "var5_ref": B["VaR0.05"], "sigma": B["sigma"]})
    D["po"] = D.index >= ETF
    D["d"] = 0.0
    for po in (True, False):                                          # ta sama normalizacja co long_eval: w każdym okresie i na każdym poziomie osobno
        m = D["po"] == po
        for lv in LEVELS:
            la, lb = (fz0_loss(X["r"], X[f"VaR{lv:g}"], X[f"ES{lv:g}"], lv)[m] for X in (A, B))
            D.loc[m, "d"] += 100 * (lb - la) / lb.mean() / len(LEVELS)
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    z = build_index(p).set_index("date")["div_rozrzut"]
    p = p.set_index("date").asfreq("D")
    dv = p["dvol_combined"]
    K = pd.DataFrame({"dvol": dv, "dvol_pct": dv.rolling(365, min_periods=200).rank(pct=True), "vix": p["vix"].ffill(limit=5), "funding": p["funding_8h_mean"], "skew": p["skew_25d"],
                      "ret30": np.log(p["price"] / p["price"].shift(30)), "ath": np.log(p["price"] / p["price"].cummax()), "niezgoda": z.reindex(p.index), "fng": p["fng_value"]})
    D = D.join(K.shift(1, freq="D"))                                  # znane dzień przed dniem, którego dotyczy prognoza
    D["weekend"] = (D.index.dayofweek >= 5).astype(float)
    k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]).sort_values("ts")
    k["r2"] = np.log(k["close"]).diff().where(k["ts"].diff() == pd.Timedelta(minutes=5)) ** 2
    g = k.groupby(k["ts"].dt.floor("D"))["r2"]
    return D.join((g.max() / g.sum()).rename("skupienie"))


def cells(x: pd.DataFrame) -> list[dict]:
    n, out = len(x), []
    for sharp in (True, False):
        for loss in (True, False):
            s = x[((x["var_h8"] < x["var_ref"]) == sharp) & ((x["r"] < x["var5_ref"]) == loss)]
            out.append({"H8": "ostrzejsza" if sharp else "łagodniejsza", "dzien": "duża strata" if loss else "zwykły", "dni": len(s), "wklad_pkt": float(s["d"].sum() / n),
                        "srednia_przewaga": float(s["d"].mean()), "mediana_roznicy_var": float((s["var_h8"] - s["var_ref"]).median())})
    return out


def jumps(x: pd.DataFrame) -> list[dict]:
    s = x[x["r"] < x["var5_ref"]].dropna(subset=["skupienie"])
    med = s["skupienie"].median()
    return [{"typ": t, "dni": len(g), "mediana_skupienia": float(g["skupienie"].median()), "sredni_zwrot": float(g["r"].mean()), "srednia_przewaga": float(g["d"].mean()),
             "wklad_pkt": float(g["d"].sum() / len(x)), "var_h8": float(g["var_h8"].median()), "var_ref": float(g["var_ref"].median())}
            for t, g in (("osuwanie", s[s["skupienie"] <= med]), ("skok", s[s["skupienie"] > med]))]


def tree_gap(tr: pd.DataFrame, te: pd.DataFrame) -> dict:
    c = list(NAMES)
    med = tr[c].median()
    t = DecisionTreeRegressor(max_depth=2, min_samples_leaf=100, random_state=0).fit(tr[c].fillna(med), tr["d"])
    use = t.predict(te[c].fillna(med)) > 0
    gap = lambda x, u: float(x["d"][u].mean() - x["d"][~u].mean()) if 0 < u.sum() < len(u) else None
    return {"w_probie": gap(tr, t.predict(tr[c].fillna(med)) > 0), "poza": gap(te, use), "udzial_dni": float(use.mean()), "drzewo": export_text(t, feature_names=[NAMES[k] for k in c], decimals=2),
            "use": use}


def main() -> None:
    D = frame()
    P = {"po ETF": D[D["po"]], "przed ETF": D[~D["po"]]}
    out = {"wynik": {k: float(-x["d"].mean()) for k, x in P.items()}, "mechanizm": {k: cells(x) for k, x in P.items()}, "osuwanie_skok": {k: jumps(x) for k, x in P.items()}}
    T = []
    for c in list(NAMES):
        q = D[c] if c == "weekend" else pd.cut(D[c], [-np.inf, *D[c].quantile([1 / 3, 2 / 3]), np.inf], labels=False)
        row = {"zmienna": NAMES[c]}
        for k, x in P.items():
            m = x["d"].groupby(q.reindex(x.index)).mean()
            row[k] = [float(v) for v in m]
            row[f"dni {k}"] = [int(v) for v in x["d"].groupby(q.reindex(x.index)).size()]
            row[f"roznica {k}"] = float(m.iloc[-1] - m.iloc[0])
        a, b = row["roznica po ETF"], row["roznica przed ETF"]
        row["powtarza_sie"] = bool(a * b > 0 and min(abs(a), abs(b)) > 3)
        T.append(row)
    out["tercyle"] = T
    a, b = P["po ETF"], P["przed ETF"]
    fwd, bwd = tree_gap(b, a), tree_gap(a, b)
    U = pd.Series(False, index=a.index)
    for f in np.array_split(np.arange(len(a)), 5):
        keep = (np.arange(len(a)) < f[0] - 10) | (np.arange(len(a)) > f[-1] + 10)
        U.iloc[f] = tree_gap(a[keep], a.iloc[f])["use"]
    cv = {"poza": float(a["d"][U].mean() - a["d"][~U].mean()), "udzial_dni": float(U.mean())}
    for t in (fwd, bwd):
        t.pop("use")
    out["drzewo"] = {"przed -> po": fwd, "po -> przed": bwd, "bloki po ETF": cv, "da_sie_wskazac": bool(min(fwd["poza"] or -1, bwd["poza"] or -1, cv["poza"]) > 0)}
    json.dump(out, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print({k: round(v, 3) for k, v in out["wynik"].items()})
    for k in P:
        print(f"\n{k}\n", pd.DataFrame(out["mechanizm"][k]).round(2).to_string(index=False), "\n", pd.DataFrame(out["osuwanie_skok"][k]).round(2).to_string(index=False))
    for t in T:
        print(f"{t['zmienna']:22s} po {np.round(t['po ETF'], 1)} przed {np.round(t['przed ETF'], 1)} {'POWTARZA SIĘ' if t['powtarza_sie'] else ''}")
    for k, t in out["drzewo"].items():
        print(k, {a: b for a, b in t.items() if a != "drzewo"} if isinstance(t, dict) else t)
    print(fwd["drzewo"], bwd["drzewo"])


if __name__ == "__main__":
    main()
