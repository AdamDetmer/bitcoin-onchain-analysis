"""Karta "Stan rynku" i tabela "spokój kontra burza" do notebooka 00. OPIS, nie test: bez wartości p i poza rejestrem testów.

Zasady zapisane przed uruchomieniem (2.01.2027):
  A. Stan rynku: ostatnia wartość każdej miary i jej miejsce (percentyl) wśród poprzednich 365 dni oraz w całej historii od 02.2018. Progi słowne: poniżej 20 - nisko,
     powyżej 80 - wysoko, reszta - w normie. Karta mówi, jak jest, a nie co będzie.
  B. Spokój kontra burza, prognozy ryzyka na jutro 2021-2026 (ta sama procedura co H8, src.risk.var_es). Informacje dokładane osobno:
       DVOL do HAR, cały rynek do HAR, a do HAR + rynek: on-chain (bez pozycji z Binance), niezgoda grup, pełny zestaw H8.
     Wynik: zmiana łącznej straty VaR i ES w % (minus = lepiej). Każda różnica jest dzielona przez średnią stratę odniesienia w tym samym stanie.
     Stan rynku rozpoznany tylko z danych znanych wcześniej, na dwa sposoby:
       reżim  - tygodniowy model Markowa oszacowany krocząco (src.regimes.oos, "MS(2) stałe"): burza, gdy prognoza na ten tydzień daje jej ponad 50%;
       opcje  - DVOL powyżej 80. percentyla własnej historii (definicja stresu używana w całej pracy).
     Epizod = dni burzy z przerwami do 10 dni. Obok wyniku zakres po usunięciu dowolnego jednego epizodu; "chwiejne", gdy zakres obejmuje zero.
  C. Ile epizodów burzy jest na wielu monetach (same ceny): zmienność z 7 dni powyżej 80. percentyla poprzednich 365 dni tej monety.
     "Własny" epizod = w jego pierwszym dniu Bitcoin jest spokojny według tej samej miary. Nie łączymy tego z pozycjami traderów.

    python -m src.summary.market_state [--jobs 6]     (CPU, ok. 2 min)
Wynik: data/processed/summary/market_state.json
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

OUT = os.path.join("data", "processed", "summary", "market_state.json")
GAP = 10
PERIODS = {"2021–2026": "2021-01-01", "po ETF-ach": "2024-01-11"}


# --- A. stan rynku ------------------------------------------------------------------------------------------------------------
def pct_rank(s: pd.Series, window: int | None) -> float:
    """Jaki % wcześniejszych dni miał wartość niższą niż ostatnia."""
    s = s.dropna()
    past = s.iloc[:-1] if window is None else s.iloc[:-1].loc[s.index[-1] - pd.Timedelta(days=window):]
    return float(100 * (past < s.iloc[-1]).mean())


def word(p: float) -> str:
    return "nisko" if p < 20 else "wysoko" if p > 80 else "w normie"


def state(panel: pd.DataFrame) -> dict:
    from src.divergence.index import build_index
    p = panel.set_index("date").sort_index()
    idx = build_index(panel).set_index("date")
    rv7 = 100 * np.sqrt(365 * (p["rv"] ** 2).rolling(7, min_periods=5).mean())
    rv30 = 100 * np.sqrt(365 * (p["rv"] ** 2).rolling(30, min_periods=24).mean())
    lev = (p["oi_btc"] / p["ex_supply_btc"].ffill(limit=3)).rolling(7, min_periods=3).mean() * 100
    S = {"zmiennosc": ("Zmienność z 7 dni", "% rocznie", rv7), "dvol": ("Zmienność oczekiwana przez opcje (DVOL)", "% rocznie", p["dvol_combined"]),
         "premia": ("DVOL minus zmienność z 30 dni", "pkt", p["dvol_combined"] - rv30), "stare": ("Ruch starych monet (CDD, 7 dni)", "mln dni", p["cdd"].rolling(7, min_periods=3).mean() / 1e6),
         "dzwignia": ("Dźwignia: otwarte pozycje do BTC na giełdach", "%", lev), "tlum": ("Nastawienie tłumu", "odch. std.", idx["tlum"]), "wieloryby": ("Nastawienie wielorybów", "odch. std.", idx["wieloryby"]),
         "instytucje": ("Nastawienie instytucji", "odch. std.", idx["instytucje"]), "niezgoda": ("Niezgoda grup", "odch. std.", idx["div_rozrzut"])}
    rows = []
    for k, (n, u, s) in S.items():
        s = s.loc["2018-02-01":].dropna()
        past = s.iloc[:-1].loc[s.index[-1] - pd.Timedelta(days=365):]
        a = pct_rank(s, 365)
        rows.append({"klucz": k, "miara": n, "jednostka": u, "dzien": f"{s.index[-1]:%Y-%m-%d}", "wartosc": float(s.iloc[-1]), "mediana_roku": float(past.median()), "percentyl_rok": a, "percentyl_historia": pct_rank(s, None),
                     "poziom": word(a), "od": f"{s.index[0]:%Y-%m-%d}"})
    w = pd.read_parquet("data/processed/regimes/oos_weekly.parquet")
    w = w[w["model"] == "MS(2) stałe"].set_index("date")["p_r1"].sort_index()
    v = pd.read_parquet("data/processed/risk/var_es.parquet")
    v = v[v["model"] == "HAR + rynek + warstwy, ogon zależny od niezgody"].set_index("date").sort_index()["VaR0.05"].dropna()
    return {"miary": rows, "rezim": {"tydzien_do": f"{w.index[-1]:%Y-%m-%d}", "p_burzy": float(w.iloc[-1]), "burza": bool(w.iloc[-1] > 0.5), "tygodni_z_rzedu": int((w > 0.5).iloc[::-1].eq(w.iloc[-1] > 0.5).cumprod().sum())},
            "var5": {"dzien": f"{v.index[-1]:%Y-%m-%d}", "wartosc": float(v.iloc[-1]), "mediana_roku": float(v.iloc[-366:-1].median())}, "cena": {"dzien": f"{p['price'].last_valid_index():%Y-%m-%d}", "usd": float(p["price"].dropna().iloc[-1])}}


# --- B. spokój kontra burza -----------------------------------------------------------------------------------------------------
def specs(groups: dict) -> dict:
    """nazwa: (zmienne zmienności, zmienne ogona, odniesienie)."""
    from src.risk.var_es import CORE
    har, mk = groups["har"], groups["har"] + groups["rynek"]
    return {"HAR": (har, [], None), "HAR + rynek": (mk, [], "HAR"), "DVOL": (har + ["iv_dvol"], [], "HAR"), "on-chain": (mk + ["onchain"], ["onchain"], "HAR + rynek"),
            "niezgoda grup": (mk + ["div_rozrzut"], ["div_rozrzut"], "HAR + rynek"), "H8": (mk + CORE, CORE, "HAR + rynek")}


def losses(X, y1, rn, refits, ends, vol, tail) -> pd.Series:
    """Łączna strata: dla każdego z trzech poziomów osobna kolumna."""
    import src.risk.var_es as V
    from src.forecast.models import OLS
    from src.regimes.evaluation import fz0_loss
    old = V._vol_specs, V.TAIL_MODELS, V.CORE
    V._vol_specs, V.TAIL_MODELS, V.CORE = (lambda g: {"m": lambda: OLS(vol)}), ({"m": "ogon"} if tail else {}), tail
    try:
        D = pd.concat([f for R, Rn in zip(refits, ends) for f in V._vol_step(X, {}, y1, rn, R, Rn)])
    finally:
        V._vol_specs, V.TAIL_MODELS, V.CORE = old
    D = D[D["model"] == ("ogon" if tail else "m")].dropna(subset=["r"]).set_index("date")
    return pd.DataFrame({lv: fz0_loss(D["r"], D[f"VaR{lv:g}"], D[f"ES{lv:g}"], lv) for lv in V.LEVELS})


def episodes(flag: pd.Series, gap: int = GAP) -> pd.Series:
    """Numer epizodu dla dni burzy (przerwa do `gap` dni = ten sam epizod); -1 poza burzą."""
    d = flag.index[flag.to_numpy()]
    n = (pd.Series(d, index=d).diff() > pd.Timedelta(days=gap)).cumsum()
    return n.reindex(flag.index).fillna(-1).astype(int)


def change(a: pd.DataFrame, b: pd.DataFrame, m: np.ndarray) -> float:
    return 100 * float(np.mean([(a[c][m].mean() - b[c][m].mean()) / b[c][m].mean() for c in a]))


def storm_flags(dates: pd.DatetimeIndex) -> dict[str, pd.Series]:
    from src.risk.long_eval import stress_flags
    w = pd.read_parquet("data/processed/regimes/oos_weekly.parquet")
    w = w[w["model"] == "MS(2) stałe"].set_index("date")["p_r1"].sort_index()
    week = dates + pd.to_timedelta((6 - dates.dayofweek) % 7, unit="D")                   # tydzień pon.-niedz. kończący się w niedzielę
    st = stress_flags(dates - pd.Timedelta(days=1))                                       # DVOL z dnia poprzedzającego dzień prognozowany
    return {"reżim": pd.Series((w.reindex(week) > 0.5).to_numpy(), dates).where(w.reindex(week).notna().to_numpy()), "opcje": pd.Series(st.to_numpy(bool), dates)}


def calm_vs_storm(panel: pd.DataFrame, jobs: int) -> dict:
    from src.divergence.index import layer_components
    from src.risk.placebo import _data
    X, groups, y1, rn, refits, ends = _data()
    w = layer_components(panel)["wieloryby"].drop(columns="top_pos_ls")
    X = X.copy()
    X["onchain"] = w.mean(axis=1).where(w.notna().sum(axis=1) >= 2).reindex(X.index)
    X["onchain"] = X["onchain"].fillna(0)
    sp = specs(groups)
    L = dict(zip(sp, Parallel(n_jobs=jobs)(delayed(losses)(X, y1, rn, refits, ends, v, t) for v, t, _ in sp.values())))
    i = L["HAR"].index
    for x in L.values():
        i = i.intersection(x.dropna().index)
    L = {k: x.loc[i] for k, x in L.items()}
    flags = storm_flags(i)
    rows, size = [], []
    for how, f in flags.items():
        for per, since in PERIODS.items():
            ok = np.asarray(i >= pd.Timestamp(since)) & f.notna().to_numpy()
            b = f.eq(True).to_numpy() & ok
            ep = episodes(pd.Series(b, i)).to_numpy()
            size.append({"stan": how, "okres": per, "dni_burzy": int(b.sum()), "dni_spokoju": int((ok & ~b).sum()), "epizody": int(ep.max() + 1)})
            for k, (_, _, ref) in sp.items():
                if ref is None:
                    continue
                r = {"stan": how, "okres": per, "informacja": k, "odniesienie": ref, "razem": change(L[k], L[ref], ok), "spokoj": change(L[k], L[ref], ok & ~b), "burza": change(L[k], L[ref], b)}
                loo = [change(L[k], L[ref], b & (ep != e)) for e in range(ep.max() + 1)] if ep.max() >= 1 else []
                # dla spokoju: kolejne odcinki spokoju między burzami, tak samo bez jednego
                c = episodes(pd.Series(ok & ~b, i), gap=1).to_numpy()
                lc = [change(L[k], L[ref], (ok & ~b) & (c != e)) for e in range(c.max() + 1)] if c.max() >= 1 else []
                r |= {"burza_zakres": [min(loo), max(loo)] if loo else None, "spokoj_zakres": [min(lc), max(lc)] if lc else None}
                r |= {"burza_chwiejne": not loo or min(loo) * max(loo) <= 0, "spokoj_chwiejne": not lc or min(lc) * max(lc) <= 0}
                rows.append(r)
    chk = pd.read_parquet("data/processed/risk/var_es.parquet")
    from src.risk.placebo import _losses
    old = _losses(chk[chk["model"].isin(["HAR + rynek", "HAR + rynek + warstwy, ogon zależny od niezgody"])])
    diff = max(float((old[lv][m].reindex(i) - L[k][lv]).abs().max()) for lv in old for m, k in (("HAR + rynek", "HAR + rynek"), ("HAR + rynek + warstwy, ogon zależny od niezgody", "H8")))
    # Dodane po pierwszym uruchomieniu (2.01.2027): wcześniejszy opis stresu (src.risk.stress_models, +7,6 pkt) zaliczał dzień do stresu według DVOL z TEGO SAMEGO dnia.
    # Ta sama miara (różnica strat w % średniej z całego okresu) dla DVOL z dnia prognozowanego i z dnia poprzedniego.
    from src.risk.long_eval import stress_flags
    J = 100 * sum((L["H8"][c] - L["HAR + rynek"][c]) / L["HAR + rynek"][c].mean() for c in L["H8"]) / 3
    s0, s1 = (stress_flags(i - pd.Timedelta(days=k)).to_numpy(bool) for k in (0, 1))
    timing = {"ten_sam_dzien": {"dni": int(s0.sum()), "zmiana_pkt": float(J[s0].mean())}, "dzien_wczesniej": {"dni": int(s1.sum()), "zmiana_pkt": float(J[s1].mean())}, "tylko_ten_sam_dzien": {"dni": int((s0 & ~s1).sum()), "zmiana_pkt": float(J[s0 & ~s1].mean())}}
    return {"wyniki": rows, "liczebnosc": size, "stres_kiedy_rozpoznany": timing, "maks_roznica_strat_z_glownym_wynikiem": diff}


# --- C. burze na wielu monetach ---------------------------------------------------------------------------------------------------
def coin_storms() -> dict:
    from src.risk.coin_panel import prices
    btc = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()["rv"] ** 2
    hot = lambda rv: (lambda s: (s > s.shift(1).rolling(365, min_periods=180).quantile(0.8)).where(s.shift(1).rolling(365, min_periods=180).count() >= 180))(rv.rolling(7, min_periods=5).mean())
    b = hot(btc)
    R, n, own, coins, per, weeks = prices()["rv"], 0, 0, 0, [], set()
    for c in R:
        h = hot(R[c]).loc["2024-01-01":].dropna().astype(bool)
        if len(h) < 180:
            continue
        ep = episodes(h)
        st = ep[ep >= 0].drop_duplicates().index
        calm = b.reindex(st)
        coins, n, own = coins + 1, n + len(st), own + int((calm == False).sum())                                       # noqa: E712
        per.append(len(st))
        weeks |= set(st[(calm == False).to_numpy()].to_period("W"))                                                     # noqa: E712
    hb = b.loc["2024-01-01":].dropna().astype(bool)
    return {"monet": coins, "epizody": n, "wlasne": own, "tygodni_ze_startem_wlasnego": len(weeks), "na_monete_mediana": float(np.median(per)), "bitcoin": int(episodes(hb).max() + 1), "od": "2024-01-01"}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    res = {"stan": state(panel), "spokoj_burza": calm_vs_storm(panel, a.jobs), "wiele_monet": coin_storms()}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(res, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(pd.DataFrame(res["stan"]["miary"]).drop(columns=["klucz"]).round(2).to_string(), "\n", {k: v for k, v in res["stan"].items() if k != "miary"})
    print(pd.DataFrame(res["spokoj_burza"]["liczebnosc"]).to_string(), "\n", pd.DataFrame(res["spokoj_burza"]["wyniki"]).round(2).to_string(), "\nróżnica z głównym wynikiem:", res["spokoj_burza"]["maks_roznica_strat_z_glownym_wynikiem"], "\n", res["wiele_monet"])


if __name__ == "__main__":
    main()
