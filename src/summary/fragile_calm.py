"""Prawdziwy i kruchy spokój: czy spokój z sygnałami ostrzegawczymi częściej kończy się burzą? OPIS, bez wartości p i poza rejestrem testów.

Zasady zapisane przed uruchomieniem (2.01.2027). Bitcoin, 2021-2026, każdy dzień t oceniany tylko z danych do dnia t.
  Burza, dwie definicje:
    reżim      - tygodniowy model Markowa oszacowany krocząco daje burzy ponad 50% (jak w src.summary.market_state);
    zmienność  - zmienność z 7 dni powyżej 80. percentyla poprzednich 365 dni (ta sama miara co dla innych monet).
  Ostrzeżenia w dniu spokoju (progi: łagodne / ostre):
    premia   - DVOL minus zmienność z 30 dni: powyżej 8 / 12 pkt;
    monety   - ruch starych monet (CDD, 7 dni): powyżej 75. / 80. percentyla poprzednich 365 dni;
    dźwignia - otwarte pozycje do BTC na giełdach (7 dni): powyżej 70. / 75. percentyla poprzednich 365 dni.
  Kruchy spokój: co najmniej 1, co najmniej 2 albo wszystkie 3 ostrzeżenia. Prawdziwy spokój: żadnego.
  A. Jaki % dni kończy się burzą w ciągu 7, 14 i 30 dni (3 dni pomijamy: reżim jest tygodniowy).
     Kontrola: kruchy dzień może po prostu mieć już wyższą zmienność. Porównujemy więc dni z tej samej piątej części bieżącego ryzyka burzy
     (reżim: prognozowane prawdopodobieństwo; zmienność: jej percentyl w roku) i ważymy liczbą dni kruchych.
     Chwiejność: zakres różnicy po usunięciu dowolnego kwartału.
  B. Zmiana straty VaR i ES (H8 i DVOL) oraz częstość przekroczeń VaR 5% w trzech stanach; stan z dnia poprzedzającego dzień prognozy.
  Odczyt A (co najmniej 1 ostrzeżenie; 2 definicje burzy x 2 zestawy progów x 7 i 14 dni = 8 porównań). Porównanie "za", gdy burza przychodzi co najmniej
     1,5 raza częściej, a różnica po kontroli i cały jej zakres bez kwartału są dodatnie. 7-8 za: wzorzec jest; 0-2: brak; inaczej: niejasny.
  Odczyt B: "H8 traci w kruchym spokoju", gdy we wszystkich 4 wariantach jej wynik jest tam gorszy niż w prawdziwym spokoju także po usunięciu dowolnego kwartału.

  DODANE PO PIERWSZYM URUCHOMIENIU (A wyszło "brak wzorca"): te same porównania dla co najmniej 2 ostrzeżeń i dla samej premii osobno przed ETF-ami i po nich
     oraz liczba burz poprzedzonych 2 ostrzeżeniami. To trop wybrany po obejrzeniu wyników, a nie wynik.
     Kontrola spóźnionego rozpoznania: DVOL reaguje na wstrząs od razu, a obie miary burzy z opóźnieniem. Liczymy więc też burze zaczynające się dopiero po
     8-21 dniach, gdy przez pierwsze 7 dni nadal trwa spokój.
  PRÓBA NA ETHEREUM, reguła zapisana 2.01.2027 przed obejrzeniem danych ETH: ta sama miara burzy (zmienność z 7 dni, 80. percentyl), ta sama premia powyżej 8 pkt z własnego
     DVOL Ethereum, burza po 8-21 dniach. "Powtarza się", gdy różnica po kontroli i cały zakres bez dowolnego kwartału są dodatnie (2021-2026); "nie powtarza się", gdy
     różnica jest ujemna; inaczej "niejasne". ETH zwykle faluje razem z BTC, więc to słabsze potwierdzenie niż zupełnie inne dane; dlatego osobno liczymy burze ETH,
     które zaczęły się, gdy Bitcoin był spokojny.

  PREMIA OPCYJNA Z BLISKA (zapisane 2.01.2027 przed uruchomieniem; próg 8 pkt bez zmian, nadal opis):
     C. Rozkład premii w kolejnych latach i przed/po ETF-ach oraz częstość burzy po 8-21 dniach według wysokości premii (poniżej 0, 0-8, powyżej 8 pkt).
     D. Strata H8 i DVOL w dniach z premią powyżej 8 pkt i w pozostałych (premia z dnia poprzedniego). "H8 traci przy drogich opcjach", gdy różnica i cały jej zakres
        bez dowolnego kwartału są dodatnie w latach 2021-2026 i po ETF-ach; "nie traci", gdy w obu okresach różnica jest ujemna lub zerowa; inaczej "nie da się tego powiedzieć".
     E. Ile nowych danych wymaga jeden test: losujemy z historii BTC 90-dniowe kawałki, składamy 1-6 lat i liczymy, jak często regresja burzy (8-21 dni) na premię i bieżące ryzyko
        (błędy Neweya-Westa, 30 dni, test dwustronny 5%) wykrywa efekt: pełny taki jak w historii oraz o połowę mniejszy. Kontrola: premia z innego losowania (brak efektu).
     DODANE PO OBEJRZENIU D (wyszło "H8 traci przy drogich opcjach"): progi 4 i 12 pkt, próg względny (premia powyżej 15% DVOL), kolejne lata, wynik bez 10 dni o największym
        wpływie, premia z 7-dniowym opóźnieniem, ten sam podział przy podobnym ryzyku burzy oraz liczba lat potrzebna, by taki efekt sprawdzić na nowych danych.

    python -m src.summary.fragile_calm [--jobs 4]      (CPU, ok. 1 min)
Wynik: data/processed/summary/fragile_calm.json, fragile_calm_days.parquet
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

OUT = os.path.join("data", "processed", "summary")
LIMITS = {"łagodne": (8.0, 75.0, 70.0), "ostre": (12.0, 80.0, 75.0)}
WARN = ["premia", "monety", "dźwignia"]
HORIZONS = (7, 14, 30)
START, ETF = pd.Timestamp("2021-01-01"), pd.Timestamp("2024-01-11")


def trailing_pct(s: pd.Series, window: int = 365, need: int = 180) -> pd.Series:
    """Percentyl dzisiejszej wartości wśród poprzednich `window` dni (bez dzisiejszego)."""
    v = s.to_numpy(float)
    out = np.full(len(v), np.nan)
    for t in range(need, len(v)):
        p = v[max(0, t - window):t]
        p = p[np.isfinite(p)]
        if np.isfinite(v[t]) and len(p) >= need:
            out[t] = 100 * (p < v[t]).mean()
    return pd.Series(out, s.index)


def days(panel: pd.DataFrame) -> pd.DataFrame:
    p = panel.set_index("date").sort_index().asfreq("D")
    rv = lambda n, m: 100 * np.sqrt(365 * (p["rv"] ** 2).rolling(n, min_periods=m).mean())
    D = pd.DataFrame({"cena": p["price"], "dvol": p["dvol_combined"], "rv7": rv(7, 5), "premia": p["dvol_combined"] - rv(30, 24)})
    D["monety"] = trailing_pct(p["cdd"].rolling(7, min_periods=3).mean())
    D["dźwignia"] = trailing_pct((p["oi_btc"] / p["ex_supply_btc"].ffill(limit=3)).rolling(7, min_periods=3).mean())
    w = pd.read_parquet("data/processed/regimes/oos_weekly.parquet")
    w = w[w["model"] == "MS(2) stałe"].set_index("date")["p_r1"].sort_index()
    D["ryzyko_reżim"] = w.reindex(D.index + pd.to_timedelta((6 - D.index.dayofweek) % 7, unit="D")).to_numpy()
    D["ryzyko_zmienność"] = trailing_pct(D["rv7"])
    D["burza_reżim"] = (D["ryzyko_reżim"] > 0.5).where(D["ryzyko_reżim"].notna())
    D["burza_zmienność"] = (D["ryzyko_zmienność"] > 80).where(D["ryzyko_zmienność"].notna())
    for k, lim in LIMITS.items():
        ok = D[WARN].notna().all(axis=1)
        D[f"ostrzeżenia_{k}"] = sum((D[c] > x).astype(float) for c, x in zip(WARN, lim)).where(ok)
    return D.loc[START:]


def ahead(storm: pd.Series, h: int) -> pd.Series:
    """Czy w dniach t+1 ... t+h wystąpi burza; brak danych w oknie bez burzy = brak odpowiedzi."""
    s = storm.astype(float)
    f = pd.concat([s.shift(-k) for k in range(1, h + 1)], axis=1)
    return f.max(axis=1).where(f.notna().all(axis=1) | f.eq(1).any(axis=1))


def adjusted(y: pd.Series, frag: pd.Series, risk: pd.Series) -> float:
    """Różnica częstości (pkt proc.) między kruchym a prawdziwym spokojem w tych samych piątych częściach ryzyka, ważona dniami kruchymi."""
    b = pd.qcut(risk.rank(method="first"), 5, labels=False)
    g = pd.DataFrame({"y": y, "f": frag.astype(bool), "b": b}).groupby(["b", "f"])["y"].agg(["mean", "size"]).unstack()
    g = g.reindex(columns=pd.MultiIndex.from_product([["mean", "size"], [False, True]])).dropna()
    w = g[("size", True)]
    return float(100 * np.average(g[("mean", True)] - g[("mean", False)], weights=w)) if len(g) else np.nan


def transitions(D: pd.DataFrame) -> list[dict]:
    rows = []
    for storm in ("reżim", "zmienność"):
        st, risk = D[f"burza_{storm}"], D[f"ryzyko_{storm}"]
        for lim in LIMITS:
            n = D[f"ostrzeżenia_{lim}"]
            for need in (1, 2, 3):
                for h in HORIZONS:
                    for per, when in (("2021–2026", D.index >= START), ("przed ETF-ami", D.index < ETF), ("po ETF-ach", D.index >= ETF)):
                        y = ahead(st, h)
                        ok = when & st.eq(0).to_numpy() & n.notna().to_numpy() & y.notna().to_numpy() & ((n == 0) | (n >= need)).to_numpy()
                        y_, f, r, q = y[ok], n[ok] >= need, risk[ok], D.index[ok].to_period("Q")
                        row = {"burza": storm, "progi": lim, "ostrzezen": need, "dni": h, "okres": per, "n_prawdziwy": int((~f).sum()), "n_kruchy": int(f.sum())}
                        if f.sum() >= 20 and (~f).sum() >= 20:
                            a, b = 100 * y_[~f].mean(), 100 * y_[f].mean()
                            loo = [adjusted(y_[q != k], f[q != k], r[q != k]) for k in q.unique()] if per == "2021–2026" else []
                            row |= {"proc_prawdziwy": a, "proc_kruchy": b, "razy": b / a if a else np.nan, "roznica_po_kontroli": adjusted(y_, f, r), "zakres": [float(np.nanmin(loo)), float(np.nanmax(loo))] if loo else None}
                        rows.append(row)
    return rows


def single(D: pd.DataFrame) -> list[dict]:
    """Każde ostrzeżenie osobno (progi łagodne), 14 dni."""
    rows = []
    for storm, per in [(s, p) for s in ("reżim", "zmienność") for p in ("2021–2026", "przed ETF-ami", "po ETF-ach")]:
        y = ahead(D[f"burza_{storm}"], 14)
        when = D.index >= START if per == "2021–2026" else D.index < ETF if per == "przed ETF-ami" else D.index >= ETF
        for c, x in zip(WARN, LIMITS["łagodne"]):
            ok = D[f"burza_{storm}"].eq(0) & D[c].notna() & y.notna() & when
            f = D.loc[ok, c] > x
            rows.append({"burza": storm, "okres": per, "ostrzezenie": c, "n_z": int(f.sum()), "proc_z": 100 * float(y[ok][f].mean()), "proc_bez": 100 * float(y[ok][~f].mean()), "roznica_po_kontroli": adjusted(y[ok], f, D.loc[ok, f"ryzyko_{storm}"])})
    return rows


def delayed_storms(D: pd.DataFrame) -> list[dict]:
    rows = []
    for storm in ("reżim", "zmienność"):
        s = D[f"burza_{storm}"]
        calm7, y = ahead(s, 7).eq(0) & s.eq(0), ahead(s, 21)
        for name, f in (("premia", D["premia"] > 8), ("co najmniej 2", D["ostrzeżenia_łagodne"] >= 2), ("co najmniej 2, ostre", D["ostrzeżenia_ostre"] >= 2)):
            base = D["premia"].notna() if name == "premia" else D["ostrzeżenia_ostre" if "ostre" in name else "ostrzeżenia_łagodne"].notna()
            for per, when in (("2021–2026", D.index >= START), ("przed ETF-ami", D.index < ETF), ("po ETF-ach", D.index >= ETF)):
                ok = calm7 & y.notna() & base & when
                g, r, q = f[ok], D.loc[ok, f"ryzyko_{storm}"], D.index[ok].to_period("Q")
                loo = [adjusted(y[ok][q != k], g[q != k], r[q != k]) for k in q.unique()]
                rows.append({"burza": storm, "ostrzezenie": name, "okres": per, "n_z": int(g.sum()), "proc_z": 100 * float(y[ok][g].mean()), "proc_bez": 100 * float(y[ok][~g].mean()), "roznica_po_kontroli": adjusted(y[ok], g, r), "zakres": [float(np.nanmin(loo)), float(np.nanmax(loo))]})
    return rows


def ethereum(D: pd.DataFrame) -> dict:
    from src.risk.eth_replication import panels
    e = panels()["ETH"].set_index("date").sort_index().asfreq("D")
    rv = lambda n, m: 100 * np.sqrt(365 * (e["rv"] ** 2).rolling(n, min_periods=m).mean())
    risk = trailing_pct(rv(7, 5)).loc[START:]
    s, prem = (risk > 80).where(risk.notna()), (e["dvol_combined"] - rv(30, 24)).loc[START:]
    y = ahead(s, 21)
    btc = D["burza_zmienność"].reindex(s.index)
    ok = s.eq(0) & ahead(s, 7).eq(0) & y.notna() & prem.notna()
    out = {"od": f"{ok.index[ok][0]:%Y-%m-%d}", "korelacja_premii_z_BTC": float(prem.corr(D["premia"]))}
    first = s.where(s.eq(1)).index.to_series().where(s.eq(1))[::-1].ffill()[::-1]                                  # najbliższy przyszły dzień burzy ETH
    own = (first.map(btc).eq(0) & y.eq(1)).astype(float)
    for name, z in (("burza", y), ("burza przy spokojnym BTC", own)):
        for per, when in (("2021–2026", s.index >= START), ("przed ETF-ami", s.index < ETF), ("po ETF-ach", s.index >= ETF)):
            m = ok & when
            f, q = prem[m] > 8, s.index[m].to_period("Q")
            loo = [adjusted(z[m][q != k], f[q != k], risk[m][q != k]) for k in q.unique()]
            out[f"{name}, {per}"] = {"n_z": int(f.sum()), "proc_z": 100 * float(z[m][f].mean()), "proc_bez": 100 * float(z[m][~f].mean()), "roznica_po_kontroli": adjusted(z[m], f, risk[m]), "zakres": [float(np.nanmin(loo)), float(np.nanmax(loo))]}
    g = out["burza, 2021–2026"]
    out["odczyt"] = "powtarza się" if g["zakres"][0] > 0 and g["roznica_po_kontroli"] > 0 else "nie powtarza się" if g["roznica_po_kontroli"] < 0 else "niejasne"
    return out


def onsets(D: pd.DataFrame) -> list[dict]:
    """Początki burz (co najmniej 10 dni spokoju przed nimi) i to, czy dzień wcześniej spokój był kruchy, obok zwykłej częstości kruchych dni."""
    rows = []
    for storm in ("reżim", "zmienność"):
        s = D[f"burza_{storm}"].astype(float)
        on = s.index[(s == 1) & (s.shift(1).rolling(10, min_periods=10).max() == 0)]
        for lim in LIMITS:
            n = D[f"ostrzeżenia_{lim}"]
            b = n.reindex(on - pd.Timedelta(days=1)).dropna()
            base = n[(s == 0) & n.notna()]
            rows.append({"burza": storm, "progi": lim, "poczatki": len(b), "z_ostrzezeniem": int((b >= 1).sum()), "dni_spokoju_z_ostrzezeniem_pct": 100 * float((base >= 1).mean()),
                         "z_dwoma": int((b >= 2).sum()), "dni_spokoju_z_dwoma_pct": 100 * float((base >= 2).mean()), "po_ETF": {"poczatki": int((b.index >= ETF).sum()), "z_dwoma": int((b[b.index >= ETF] >= 2).sum())}})
    return rows


PERIODS = (("2021–2026", START, None), ("przed ETF-ami", START, ETF - pd.Timedelta(days=1)), ("po ETF-ach", ETF, None))


def premium_history(D: pd.DataFrame) -> dict:
    D = D.loc[START:]
    desc = lambda p: {"dni": int(p.notna().sum()), "mediana": float(p.median()), "p10": float(p.quantile(0.1)), "p90": float(p.quantile(0.9)), "proc_powyzej_8": 100 * float((p.dropna() > 8).mean())}
    rows = [{"okres": str(y)} | desc(g) for y, g in D["premia"].groupby(D.index.year)] + [{"okres": n} | desc(D["premia"].loc[a:b]) for n, a, b in PERIODS[1:]]
    for r in rows:                                                                       # to samo względem poziomu DVOL: 8 pkt znaczy więcej, gdy DVOL jest niski
        g = D.loc[r["okres"]] if r["okres"].isdigit() else D.loc[dict((n, slice(a, b)) for n, a, b in PERIODS)[r["okres"]]]
        r["mediana_proc_DVOL"] = 100 * float((g["premia"] / g["dvol"]).median())
    s = D["burza_zmienność"]
    y, ok = ahead(s, 21), s.eq(0) & ahead(s, 7).eq(0) & D["premia"].notna()
    lev = []
    for n, a, b in PERIODS:
        for k, lo, hi in (("poniżej 0", -np.inf, 0), ("0–8", 0, 8), ("powyżej 8", 8, np.inf)):
            m = (ok & y.notna() & (D["premia"] > lo) & (D["premia"] <= hi)).loc[a:b]
            v = y.loc[a:b][m]
            lev.append({"okres": n, "premia_pkt": k, "dni": int(m.sum()), "proc_burza": 100 * float(v.mean())})
    return {"rozklad": rows, "burza_wg_premii": lev}


def nw_t(y: np.ndarray, X: np.ndarray, lag: int = 30) -> float:
    """Statystyka t pierwszej kolumny X (błędy Neweya-Westa)."""
    B = np.linalg.pinv(X.T @ X)
    u = X * (y - X @ (B @ (X.T @ y)))[:, None]
    M = u.T @ u
    for k in range(1, lag + 1):
        G = u[k:].T @ u[:-k]
        M += (1 - k / (lag + 1)) * (G + G.T)
    return float((B @ (X.T @ y))[0] / np.sqrt((B @ M @ B)[0, 0]))


def data_needed(D: pd.DataFrame, reps: int = 400, block: int = 90) -> list[dict]:
    D = D.loc[START:]
    s = D["burza_zmienność"]
    y, r = ahead(s, 21), D["ryzyko_zmienność"] / 100
    ok = (s.eq(0) & ahead(s, 7).eq(0) & y.notna() & D["premia"].notna() & r.notna()).to_numpy()
    f, y, r, n = (D["premia"] > 8).to_numpy(float), y.fillna(0).to_numpy(float), r.fillna(0).to_numpy(float), len(D)
    rng, out = np.random.default_rng(0), []
    draw = lambda m: np.concatenate([np.arange(a, a + block) for a in rng.integers(0, n - block, m)])
    for years in (1, 2, 3, 4, 6):
        m, hits = round(365 * years / block), {"pełny": [], "połowa": [], "brak": []}
        for _ in range(reps):
            i, j = draw(m), draw(m)
            half = np.where(np.repeat(rng.random(m) < 0.5, block), f[i], f[j])           # w połowie kawałków premia pochodzi z innego okresu, więc nic nie mówi
            for name, g in (("pełny", f[i]), ("połowa", half), ("brak", f[j])):
                k = ok[i]
                X = np.column_stack([g, r[i], np.ones(len(i))])[k]
                t = nw_t(y[i][k], X) if 0 < X[:, 0].sum() < len(X) else 0.0
                hits[name].append(abs(t) > 1.96)
        out.append({"lata": years} | {name: 100 * float(np.mean(h)) for name, h in hits.items()})
    return out


def h8_checks(D: pd.DataFrame, loss: pd.DataFrame, ref: pd.DataFrame, reps: int = 400, block: int = 90) -> dict:
    """Chwiejność różnicy H8 między dniami z drogimi i zwykłymi opcjami."""
    from src.summary.market_state import change
    i = loss.index
    at = lambda s, lag=1: s.reindex(i - pd.Timedelta(days=lag)).to_numpy(float)
    prem, rel, risk = at(D["premia"]), at(100 * D["premia"] / D["dvol"]), at(D["ryzyko_zmienność"])
    gap = lambda hi, lo: change(loss, ref, hi) - change(loss, ref, lo)
    post, every = np.asarray(i >= ETF), np.ones(len(i), bool)
    out = {"warianty": []}
    for name, x, c in (("próg 4 pkt", prem, 4), ("próg 8 pkt", prem, 8), ("próg 12 pkt", prem, 12), ("premia powyżej 15% DVOL", rel, 15), ("premia sprzed 7 dni", at(D["premia"], 7), 8)):
        row = {"wariant": name}
        for per, w in (("2021–2026", every), ("po ETF-ach", post)):
            hi, lo = w & (x > c), w & (x <= c)
            row |= {f"n, {per}": int(hi.sum()), f"różnica, {per}": gap(hi, lo) if hi.sum() >= 20 else None}
        out["warianty"].append(row)
    d = ((loss - ref) / ref.mean()).mean(axis=1).to_numpy(float)                          # dzienna zmiana straty, średnio z trzech poziomów
    for per, w in (("2021–2026", every), ("po ETF-ach", post)):
        hi, lo = w & (prem > 8), w & (prem <= 8)
        side = np.where(hi, d - d[hi].mean(), np.where(lo, d[lo].mean() - d, -np.inf))       # wkład dnia w różnicę na niekorzyść H8
        keep = np.ones(len(i), bool)
        keep[np.argsort(side)[-10:]] = False
        out[f"bez 10 dni, {per}"] = gap(hi & keep, lo & keep)
        g = np.array([(gap(hi & b, lo & b), (hi & b).sum()) for b in (np.nan_to_num(risk, nan=-1) // 20.0001 == k for k in range(5)) if (hi & b).sum() >= 10 and (lo & b).sum() >= 10])
        out[f"przy podobnym ryzyku, {per}"] = float(np.average(g[:, 0], weights=g[:, 1]))
    out["lata"] = [{"rok": int(y), "n": int((k & (prem > 8)).sum()), "roznica": gap(k & (prem > 8), k & (prem <= 8)) if (k & (prem > 8)).sum() >= 20 else None} for y in sorted(set(i.year)) for k in [np.asarray(i.year == y)]]
    rng, out["ile_danych"] = np.random.default_rng(1), []
    z, f = d, (prem > 8).astype(float)
    for per, w in (("2021–2026", every), ("po ETF-ach", post)):
        a = np.flatnonzero(w)[0]
        for years in (0.5, 1, 2, 3, 5):
            m, h = max(1, round(365 * years / block)), {"efekt": [], "brak": []}
            for _ in range(reps):
                p, q = (np.concatenate([np.arange(s, s + block) for s in rng.integers(a, len(i) - block, m)]) for _ in range(2))
                for name, g in (("efekt", f[p]), ("brak", f[q])):
                    h[name].append(abs(nw_t(z[p], np.column_stack([g, np.ones(len(p))]), 10)) > 1.96 if 0 < g.sum() < len(g) else False)
            out["ile_danych"].append({"z okresu": per, "lata": years} | {k: 100 * float(np.mean(v)) for k, v in h.items()})
    return out


def performance(D: pd.DataFrame, jobs: int) -> tuple[list, dict, dict]:
    from src.risk.placebo import _data
    from src.summary.market_state import change, losses, specs
    X, groups, y1, rn, refits, ends = _data()
    X = X.copy()
    X["onchain"] = 0.0
    sp = {k: v for k, v in specs(groups).items() if k in ("HAR", "HAR + rynek", "DVOL", "H8")}
    L = dict(zip(sp, Parallel(n_jobs=jobs)(delayed(losses)(X, y1, rn, refits, ends, v, t) for v, t, _ in sp.values())))
    i = L["HAR"].dropna().index
    for x in L.values():
        i = i.intersection(x.dropna().index)
    L = {k: x.loc[i] for k, x in L.items()}
    V = pd.read_parquet("data/processed/risk/var_es.parquet")
    V = V[V["model"] == "HAR + rynek + warstwy, ogon zależny od niezgody"].set_index("date").reindex(i)
    hit = (V["r"] <= V["VaR0.05"]).to_numpy()
    prev = D.reindex(i - pd.Timedelta(days=1)).set_axis(i)
    q = i.to_period("Q")
    rows = []
    for storm in ("reżim", "zmienność"):
        s = prev[f"burza_{storm}"].astype(float)
        for lim in LIMITS:
            n = prev[f"ostrzeżenia_{lim}"]
            M = {"prawdziwy spokój": (s.eq(0) & n.eq(0)).to_numpy(), "kruchy spokój": (s.eq(0) & n.ge(1)).to_numpy(), "burza": (s.eq(1) & n.notna()).to_numpy()}
            for per, when in (("2021–2026", np.ones(len(i), bool)), ("po ETF-ach", np.asarray(i >= ETF))):
                r = {"burza_def": storm, "progi": lim, "okres": per}
                for m, mask in M.items():
                    k = mask & when
                    r[m] = {"dni": int(k.sum())} | ({"H8": change(L["H8"], L["HAR + rynek"], k), "DVOL": change(L["DVOL"], L["HAR"], k), "przekroczenia_VaR5_pct": 100 * float(hit[k].mean())} if k.sum() >= 20 else {})
                a, b = M["kruchy spokój"] & when, M["prawdziwy spokój"] & when
                if a.sum() >= 20 and b.sum() >= 20:
                    d = [change(L["H8"], L["HAR + rynek"], a & (q != k)) - change(L["H8"], L["HAR + rynek"], b & (q != k)) for k in q[when].unique()]
                    r["H8_kruchy_minus_prawdziwy"] = {"roznica": r["kruchy spokój"]["H8"] - r["prawdziwy spokój"]["H8"], "zakres": [min(d), max(d)]}
                rows.append(r)
    hp, pr = prev["premia"].gt(8).to_numpy(), prev["premia"].notna().to_numpy()
    calm = prev["burza_zmienność"].eq(0).to_numpy()
    rich = []
    for days_, base in (("wszystkie dni", pr), ("dni spokoju", pr & calm)):
        for per, a, b in PERIODS:
            when = base & np.asarray(i >= a) & (np.ones(len(i), bool) if b is None else np.asarray(i <= b))
            hi, lo = when & hp, when & ~hp
            r = {"dni": days_, "okres": per, "n_premia": int(hi.sum()), "n_bez": int(lo.sum())}
            for name, ref in (("H8", "HAR + rynek"), ("DVOL", "HAR")):
                diff = lambda e: change(L[name], L[ref], hi & e) - change(L[name], L[ref], lo & e)
                d = [diff(np.asarray(q != k)) for k in q[when].unique()]
                r |= {f"{name}_premia": change(L[name], L[ref], hi), f"{name}_bez": change(L[name], L[ref], lo), f"{name}_roznica": diff(np.ones(len(i), bool)), f"{name}_zakres": [min(d), max(d)]}
            r |= {"VaR5_premia": 100 * float(hit[hi].mean()), "VaR5_bez": 100 * float(hit[lo].mean())}
            rich.append(r)
    two = [r for r in rich if r["dni"] == "wszystkie dni" and r["okres"] != "przed ETF-ami"]
    rich = {"chwiejnosc": h8_checks(D, L["H8"], L["HAR + rynek"]), "wyniki": rich, "odczyt": "H8 traci przy drogich opcjach" if all(r["H8_zakres"][0] > 0 for r in two) else "H8 nie traci przy drogich opcjach" if all(r["H8_roznica"] <= 0 for r in two) else "nie da się tego powiedzieć"}
    full = [r["H8_kruchy_minus_prawdziwy"] for r in rows if r["okres"] == "2021–2026"]
    return rows, {"gorzej_i_stabilnie": sum(x["zakres"][0] > 0 for x in full), "z": len(full), "odczyt": "H8 traci w kruchym spokoju" if all(x["zakres"][0] > 0 for x in full) else "nie da się tego powiedzieć"}, rich


def reading(T: list[dict]) -> dict:
    c = [r for r in T if r["ostrzezen"] == 1 and r["dni"] in (7, 14) and r["okres"] == "2021–2026"]
    good = [r.get("razy", 0) >= 1.5 and r["roznica_po_kontroli"] > 0 and r["zakres"][0] > 0 for r in c]
    k = int(sum(good))
    return {"za": k, "z": len(c), "odczyt": "wzorzec jest" if k >= 7 else "brak wzorca" if k <= 2 else "niejasny"}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=4)
    a = ap.parse_args()
    D = days(pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date"))
    T = transitions(D)
    perf, rb, rich = performance(D, a.jobs)
    res = {"odczyt_przejscia": reading(T), "odczyt_H8": rb, "przejscia": T, "osobno": single(D), "poczatki": onsets(D), "burza_po_8_21_dniach": delayed_storms(D), "ethereum": ethereum(D), "straty": perf, "premia_z_bliska": premium_history(D) | {"H8": rich, "ile_danych": data_needed(D)}}
    os.makedirs(OUT, exist_ok=True)
    json.dump(res, open(os.path.join(OUT, "fragile_calm.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    D.reset_index().to_parquet(os.path.join(OUT, "fragile_calm_days.parquet"), index=False)
    pd.set_option("display.width", 250)
    t = pd.DataFrame(T)
    print(res["odczyt_przejscia"], "\n", t[(t["okres"] == "2021–2026")].round(1).to_string(index=False), "\n", t[(t["okres"] != "2021–2026") & (t["ostrzezen"] == 1) & (t["dni"] == 14)].round(1).to_string(index=False))
    print(pd.DataFrame(res["osobno"]).round(1).to_string(index=False), "\n", pd.DataFrame(res["poczatki"]).round(1).to_string(index=False), "\n", rb)
    for r in perf:
        print({k: ({x: round(y, 2) if not isinstance(y, list) else [round(z, 2) for z in y] for x, y in v.items()} if isinstance(v, dict) else v) for k, v in r.items()})


if __name__ == "__main__":
    main()
