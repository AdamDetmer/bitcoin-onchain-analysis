"""Liczby, które pojawiają się w tekstach wniosków, a nie stoją w żadnej tabeli. Liczone jeszcze raz z zapisanych danych, tymi samymi wzorami co w notebookach.

Służy kontroli liczb (src/summary/number_check.py): dzięki temu każda taka liczba ma zapisane źródło. To opis istniejących wyników, bez nowych testów hipotez.
- stały_sklad: t dla indeksu tłumu, różnicy tłum − wieloryby i rozrzutu w indeksie o stałym składzie (regresja z sekcji 4.2 notebooka 02, zmienność 30 dni),
- rozrzut_ponad_niepewnoscia: t rozrzutu, gdy w regresji jest dana miara niepewności (sekcja 4 notebooka 08),
- przeplyw_szokow: średnie roczne z okien kroczących (sekcja 3 notebooka 08),
- korekty: p po poprawce Bonferroniego (w tekstach stoi samo p po korekcie),
- bilans_h8: suma przewagi H8 w dniach dużej straty i w zwykłe dni (notebook 16 pokazuje osobno dni z ostrzejszą i łagodniejszą prognozą),
- polnoc: zakres poprawy dla godzin końca doby i część efektu, która zostaje bez pierwszej godziny doby,
- przejscia_z_rozrzutem: prognozy dzienne modelu TVTP z rozrzutem wobec stałych przejść (sekcja 5 notebooka 03), także bez najlepszych dni.

    python -m src.summary.text_numbers      (CPU, kilka sekund)
Wynik: data/processed/summary/text_numbers.json
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
from statsmodels.regression.linear_model import OLS
from statsmodels.tools.tools import add_constant

from src.divergence.index import build_index, future_targets
from src.macro.data import uncertainty_frame
from src.regimes.evaluation import diebold_mariano, qlike

OUT = Path("data/processed/summary/text_numbers.json")
START, ETF = "2018-02-01", "2024-01-11"
CONTROLS = ["rv_d", "rv_w", "rv_m", "ret_past30"]


def t_value(data: pd.DataFrame, target: str, columns: list[str], wanted: str, lags: int) -> float:
    d = data[[target] + columns + CONTROLS].dropna()
    x = d[columns + CONTROLS].copy()
    for c in columns:
        x[c] = (x[c] - x[c].mean()) / x[c].std()
    return float(OLS(d[target], add_constant(x)).fit(cov_type="HAC", cov_kwds={"maxlags": lags}).tvalues[wanted])


def transitions() -> dict:
    o = pd.read_parquet("data/processed/regimes/oos_daily.parquet").set_index("date")
    var, score = o.pivot_table(index=o.index, columns="model", values="var"), o.pivot_table(index=o.index, columns="model", values="logscore")
    rv2 = np.exp(2 * o.groupby(level=0)["lrv"].first())
    loss = var.apply(lambda h: qlike(rv2, h))
    new, ref, out = "TVTP: rozrzut", "MS(2) stałe", {}

    def compare(a: pd.Series, b: pd.Series, drop: int = 0) -> dict:
        d = (a - b).dropna().sort_values()
        keep = d.index[drop:]
        a, b = a.loc[a.index.isin(keep)], b.loc[b.index.isin(keep)]
        return {"zmiana_pct": float(100 * (a.mean() / b.mean() - 1)), "istotnosc": diebold_mariano(a, b)["p"], "dni": len(keep)}

    for name, (start, end) in {"cały okres": (None, None), "przed ETF": (None, "2024-01-10"), "po ETF": (ETF, None)}.items():
        out[name] = {"QLIKE": compare(loss[new].loc[start:end], loss[ref].loc[start:end]),
                     "QLIKE bez 10 najlepszych dni": compare(loss[new].loc[start:end], loss[ref].loc[start:end], 10),
                     "log score": compare(-score[new].loc[start:end], -score[ref].loc[start:end]),
                     "log score bez 5 najlepszych dni": compare(-score[new].loc[start:end], -score[ref].loc[start:end], 5)}
    return out


def derived() -> dict:
    """Sumy i proste przeliczenia pól z zapisanych wyników."""
    def read(name: str) -> dict:
        return json.loads(Path(f"data/processed/{name}.json").read_text(encoding="utf-8"))
    balance = {period: {day: sum(r["wklad_pkt"] for r in rows if r["dzien"] == day) for day in ("duża strata", "zwykły")}
               for period, rows in read("risk/when_wins")["mechanizm"].items()}
    tests = read("risk/midnight")["tests"]
    hours = {r["x"]: r["zmiana_pct"] for r in tests if r["rodzaj"] == "godzina"}
    near, late = [hours[h] for h in (23, 1, 4, 5, 6)], [hours[h] for h in range(15, 21)]
    first_hour = read("risk/midnight")["C"]["60"] / hours[0]
    spread = next(r for r in read("risk/polymarket")["zwiazki"] if r["zmienna"] == "div_rozrzut")
    return {"bilans_h8": balance, "korekty": {"H5, 7 miar": 7 * read("regimes/h5_calibration")["p"], "optymizm Polymarketu a rozrzut, 5 porównań": 5 * spread["p"]},
            "polnoc": {"sąsiednie i ranne: najsłabiej": max(near), "sąsiednie i ranne: najmocniej": min(near), "15-20: najsłabiej": max(late), "15-20: najmocniej": min(late),
                       "zostaje bez pierwszej godziny, pct": 100 * first_hour}}


def main() -> None:
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    targets = {h: future_targets(panel, horizon=h).set_index("date") for h in (7, 30)}
    fixed = build_index(panel, fixed=True).set_index("date").join(targets[30]).loc[START:]
    index = build_index(panel).set_index("date")
    uncertainty = uncertainty_frame(panel)
    crowd_whales = next(c for c in fixed.columns if c.startswith("div_") and "tlum" in c and "wiel" in c)
    result = {"stały_sklad": {name: t_value(fixed, "rv_fwd30", [c], c, 30) for name, c in
                              {"tłum": "tlum", "tłum − wieloryby": crowd_whales, "rozrzut": "div_rozrzut"}.items()},
              "rozrzut_ponad_niepewnoscia": [], "przeplyw_szokow": {}, "przejscia_z_rozrzutem": transitions(), **derived()}
    for u in uncertainty.columns:
        row = {"miara": u}
        for h, t in targets.items():
            d = t.join(index["div_rozrzut"]).loc[START:].join(uncertainty[u])
            row[f"t_{h}"] = t_value(d, f"rv_fwd{h}", [u, "div_rozrzut"], "div_rozrzut", h)
            row["do"] = f"{d.dropna(subset=[u]).index.max():%Y-%m}"
        result["rozrzut_ponad_niepewnoscia"].append(row)
    for name in ("returns", "iv"):
        s = pd.read_parquet(f"data/processed/macro/spillover_{name}.parquet")
        result["przeplyw_szokow"][name] = {str(y): {c: float(v) for c, v in g.mean().items()} for y, g in s.groupby(s.index.year)}
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
