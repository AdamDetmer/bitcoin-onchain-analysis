"""Szerokość stresu: czy burza na wielu altcoinach wyprzedza burzę na Bitcoinie? OPIS, bez wartości p i poza rejestrem testów.

Zasady zapisane przed uruchomieniem (2.01.2027). Monety i ceny jak w src.risk.coin_panel (132 monety, także wycofane). Od połowy 2022 r., bo percentyle wymagają historii.
  Stres monety: zmienność z 7 dni powyżej 80. percentyla jej poprzednich 365 dni (ta sama miara co burza Bitcoina w src.summary.fragile_calm).
  SBI - % monet w stresie. Z definicji zwykle ok. 20%, dlatego próg "szeroki stres" to 20%; pomocniczo 40%.
  DSB - % monet, których suma kwadratów ujemnych zwrotów z 7 dni przekracza 80. percentyl poprzednich 365 dni. Próg jak w SBI.
  SCI - jaka część nadwyżki zmienności ponad zwykły poziom (mediana 365 dni) przypada na 10% najbardziej zestresowanych monet. Wysoka = stres skupiony.
  A. Spokojny Bitcoin: jak często burza zaczyna się po 3-7 i po 8-21 dniach (do tego czasu trwa spokój), gdy SBI jest powyżej i poniżej 20%.
     Porównujemy dni z tej samej piątej części bieżącego ryzyka Bitcoina; zakres = wynik bez dowolnego kwartału.
  B. Prognoza zmienności Bitcoina na 7 dni poza próbą (2024-2026, uczenie na rosnącym oknie): HAR z DVOL, a potem z dodanym SBI, DSB albo SCI. Miara QLIKE. W drugą stronę:
     prognoza średniej zmienności altcoinów z ich HAR, a potem z HAR Bitcoina.
  Odczyt (tylko SBI, próg 20%): "stres altcoinów wyprzedza Bitcoina", gdy w obu oknach A różnica i cały zakres są dodatnie, a w B błąd spada o co najmniej 1%;
     "nie wyprzedza", gdy w B błąd nie spada i w co najmniej jednym oknie A zakres obejmuje zero lub różnica jest ujemna; inaczej "niejasne".
  Ograniczenie znane z góry: celem jest jeden Bitcoin, więc liczba niezależnych prób to liczba jego burz, a nie liczba monet. Inny zestaw monet z tego samego okresu nie jest
     niezależnym sprawdzeniem, bo opisuje te same burze.

    python -m src.summary.stress_breadth      (CPU, poniżej minuty)
Wynik: data/processed/summary/stress_breadth.json, stress_breadth_days.parquet
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.summary.fragile_calm import ETF, OUT, adjusted, ahead, trailing_pct

TEST, H = pd.Timestamp("2024-01-01"), 7


def breadth(r: pd.DataFrame, rv: pd.DataFrame, jobs: int = 6) -> pd.DataFrame:
    vol = np.sqrt(rv.rolling(7, min_periods=5).mean())
    down = np.sqrt((r.clip(upper=0) ** 2).where(r.notna()).rolling(7, min_periods=5).mean())
    pct = lambda X: pd.concat(Parallel(n_jobs=jobs)(delayed(trailing_pct)(X[c]) for c in X), axis=1)
    a, b = pct(vol), pct(down)
    over = (vol / vol.rolling(365, min_periods=180).median().shift(1) - 1).clip(lower=0)
    n = a.notna().sum(axis=1)
    top = over.apply(lambda x: x.dropna().nlargest(max(1, round(0.1 * x.notna().sum()))).sum() / x.sum() if x.sum() > 0 else np.nan, axis=1)
    D = pd.DataFrame({"monet": n, "SBI": 100 * (a > 80).sum(axis=1) / n, "DSB": 100 * (b > 80).sum(axis=1) / b.notna().sum(axis=1), "SCI": 100 * top})
    D["rv_alt"] = np.exp(np.log(rv.where(rv > 0)).mean(axis=1))
    return D.where(n >= 30)


def onset(s: pd.Series, a: int, b: int) -> tuple[pd.Series, pd.Series]:
    """Dni spokoju, po których spokój trwa jeszcze a-1 dni; czy burza zaczyna się w dniach a..b."""
    y = ahead(s, b)
    return s.eq(0) & ahead(s, a - 1).eq(0) & y.notna(), y


def compare(f: pd.Series, s: pd.Series, risk: pd.Series, a: int, b: int, when) -> dict:
    ok, y = onset(s, a, b)
    ok = ok & f.notna() & risk.notna() & when
    g, z, r, q = f[ok].astype(bool), y[ok], risk[ok], f.index[ok].to_period("Q")
    loo = [adjusted(z[q != k], g[q != k], r[q != k]) for k in q.unique()]
    return {"okno": f"{a}–{b}", "n_szeroki": int(g.sum()), "n_waski": int((~g).sum()), "proc_szeroki": 100 * float(z[g].mean()), "proc_waski": 100 * float(z[~g].mean()),
            "roznica_po_kontroli": adjusted(z, g, r), "zakres": [float(np.nanmin(loo)), float(np.nanmax(loo))]}


def har(v: pd.Series) -> pd.DataFrame:
    return pd.DataFrame({"d": np.log(v), "w": np.log(v.rolling(7, min_periods=5).mean()), "m": np.log(v.rolling(30, min_periods=24).mean())})


def oos(v: pd.Series, X: dict[str, pd.DataFrame]) -> dict:
    """QLIKE prognozy średniej wariancji z 7 dni; nowe oszacowanie co miesiąc, uczenie tylko na celach znanych w dniu prognozy."""
    y = v.rolling(H).mean().shift(-H)
    use = pd.concat([y.rename("y"), *[x.add_prefix(k) for k, x in X.items()]], axis=1).dropna().index
    loss = {}
    for name, x in X.items():
        A, t = np.column_stack([np.ones(len(use)), x.loc[use]]), np.log(y.loc[use]).to_numpy()
        p = pd.Series(np.nan, use)
        for m in pd.period_range(TEST, use.max(), freq="M"):
            tr, te = use < m.start_time - pd.Timedelta(days=H), (use >= m.start_time) & (use <= m.end_time)
            b = np.linalg.lstsq(A[tr], t[tr], rcond=None)[0]
            e = t[tr] - A[tr] @ b
            p[te] = np.exp(A[te] @ b) * np.exp(e).mean()
        k = y.loc[use] / p
        loss[name] = (k - np.log(k) - 1).dropna()
    ref = next(iter(X))
    return {"dni": len(loss[ref])} | {n: {"zmiana_bledu_pct": 100 * float(l.mean() / loss[ref].mean() - 1), "lata": {str(y_): 100 * float(l[l.index.year == y_].mean() / loss[ref][l.index.year == y_].mean() - 1) for y_ in (2024, 2025, 2026)}} for n, l in loss.items() if n != ref}


def reading(A: list[dict], gain: float) -> str:
    good = [x["roznica_po_kontroli"] > 0 and x["zakres"][0] > 0 for x in A]
    return "stres altcoinów wyprzedza Bitcoina" if all(good) and gain <= -1 else "stres altcoinów nie wyprzedza Bitcoina" if gain >= 0 and not all(good) else "niejasne"


def main() -> None:
    from src.risk.coin_panel import prices
    P = prices()
    D = breadth(P["r"], P["rv"]).asfreq("D")
    B = pd.read_parquet(os.path.join(OUT, "fragile_calm_days.parquet")).set_index("date")
    rv = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")["rv"].sort_index() ** 2
    D = D.join(B[["burza_zmienność", "ryzyko_zmienność", "dvol"]]).assign(rv_btc=rv).loc["2022-07-01":"2026-12-21"]
    D = D[D["SBI"].notna().cummax()]
    s, risk, every = D["burza_zmienność"], D["ryzyko_zmienność"], pd.Series(True, D.index)
    A = [{"wskaznik": k, "prog": c, "okres": per} | compare((D[k] > c).where(D[k].notna()), s, risk, a, b, w) for k, c in (("SBI", 20), ("SBI", 40), ("DSB", 20)) for per, w in (("całość", every), ("po ETF-ach", every & (D.index >= ETF))) for a, b in ((3, 7), (8, 21))]
    med = D["SCI"].expanding(90).median().shift(1)
    wide = D["SBI"] > 20
    w = wide & med.notna()                                # po uruchomieniu: przy szerokim stresie SCI był prawie zawsze poniżej mediany, więc nie ma z czym porównać "stresu skupionego"
    sci = {"korelacja_z_SBI": float(D["SCI"].corr(D["SBI"])), "proc_dni_szerokiego_stresu_z_SCI_ponizej_mediany": 100 * float((D["SCI"] < med)[w].mean()), "dni": int(w.sum())}
    base = pd.concat([har(D["rv_btc"]), np.log(D["dvol"]).rename("dvol")], axis=1)
    btc = oos(D["rv_btc"], {"HAR + DVOL": base} | {k: base.assign(x=D[k]) for k in ("SBI", "DSB", "SCI")} | {"HAR altcoinów": base.join(har(D["rv_alt"]).add_prefix("a_"))})
    alt = oos(D["rv_alt"], {"HAR altcoinów": har(D["rv_alt"]), "HAR Bitcoina": har(D["rv_alt"]).join(har(D["rv_btc"]).add_prefix("b_"))})
    starts = s.eq(1) & s.shift(1).eq(0)
    x, z = np.log(D["rv_btc"]).diff(), np.log(D["rv_alt"]).diff()
    res = {"odczyt": reading([r for r in A if r["wskaznik"] == "SBI" and r["prog"] == 20 and r["okres"] == "całość"], btc["SBI"]["zmiana_bledu_pct"]), "od": f"{D.index[0]:%Y-%m-%d}", "do": f"{D.index[-1]:%Y-%m-%d}",
           "burze_BTC": int(starts.sum()), "burze_BTC_po_ETF": int(starts[starts.index >= ETF].sum()), "SBI_mediana": {"spokojny BTC": float(D["SBI"][s == 0].median()), "burza BTC": float(D["SBI"][s == 1].median())},
           "korelacja_SBI": {"z ryzykiem BTC": float(D["SBI"].corr(risk)), "ze zmiennością altcoinów (log, 7 dni)": float(D["SBI"].corr(np.log(D["rv_alt"].rolling(7).mean())))},
           "SBI_wokol_startu": {str(k): float(D["SBI"].shift(-k)[starts].mean()) for k in range(-14, 15)}, "korelacja_zmian_dziennych": {str(k): float(x.corr(z.shift(k))) for k in range(-3, 4)},
           "SCI": sci, "A": A, "B_bitcoin": btc, "B_altcoiny": alt}
    json.dump(res, open(os.path.join(OUT, "stress_breadth.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    D.rename_axis("date").reset_index().to_parquet(os.path.join(OUT, "stress_breadth_days.parquet"), index=False)
    f = lambda v: {k: f(x) for k, x in v.items()} if isinstance(v, dict) else [f(x) for x in v] if isinstance(v, list) else round(v, 2) if isinstance(v, float) else v
    for k, v in f(res).items():
        print(k, v) if k != "A" else print(pd.DataFrame(v).to_string(index=False))


if __name__ == "__main__":
    main()
