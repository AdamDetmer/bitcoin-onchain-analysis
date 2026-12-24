"""Czy sygnał pozycji największych traderów powtarza się poza kontraktem Binance BTCUSDT (H4, H8).

Najpoważniejsza słabość pracy: warstwa wielorybów opiera się w dużej mierze na jednej mierze z jednego kontraktu
(top_pos_ls, BTCUSDT). Podstawiamy w jej miejsce tę samą miarę z innych rynków (src.market.positioning_alt):
BTCUSD_PERP (COIN-M, zabezpieczenie w BTC) i ETHUSDT, budujemy indeksy od nowa i powtarzamy:
  - H8: model z ogonem zależnym od nastrojów, uczenie co miesiąc od 01.2021, łączna strata FZ0 vs HAR + rynek,
  - H4: regresja zmienności kolejnych 30 dni na rozrzucie grup (kontrola HAR i zwrotu, HAC 30).

USTALONE PRZED OBEJRZENIEM DANYCH (24.12.2026):
  - wariant główny: średnia z-score COIN-M i ETH w miejsce BTCUSDT; "sygnał się powtarza", jeżeli po 11.01.2024
    model z nim ma niższą stratę niż model BEZ żadnych pozycji traderów (DM jednostronny, p < 0,05);
  - pomocniczo każde źródło osobno, wszystkie trzy razem i H4 na wspólnej próbie; bez wyboru najlepszego wariantu;
  - fundusze lewarowane z CFTC tylko opisowo i osobno: ich pozycja krótka na CME to zwykle arbitraż bazowy
    (kupno spot / ETF i sprzedaż kontraktu), a nie zakład na spadek, więc znak jest niejednoznaczny;
  - żaden wariant nie zmienia modelu z prerejestracji testu na żywo.
Zmiana techniczna po pobraniu plików, przed obejrzeniem jakichkolwiek wyników: archiwum COIN-M ma proporcje największych
traderów dopiero od 30.06.2026 (wcześniej kolumny są puste), więc wariant główny to praktycznie ETH, a wspólną próbę H4
wyznaczają BTCUSDT i ETHUSDT.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.market.positioning_alt && python -m src.risk.positioning [--jobs 6]
Wynik: data/processed/risk/positioning.json
"""
from __future__ import annotations

import argparse
import json
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.market.positioning_alt import path
from src.risk.anatomy import PERIODS, forecasts, joint, summary
from src.risk.long_eval import ETF, LEVELS, REF, VAR_ES
from src.risk.placebo import TAIL, _data, _losses

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk", "positioning.json")
TOP, CM, ETH, LEV = "BTCUSDT", "BTCUSD_PERP", "ETHUSDT", "CFTC fundusze lewarowane"
VARIANTS = {"BTCUSDT (obecny model)": [TOP], "bez pozycji traderów": [], "COIN-M + ETH (główny)": [CM, ETH],
            "tylko COIN-M": [CM], "tylko ETH": [ETH], "wszystkie trzy": [TOP, CM, ETH], "CFTC fundusze lewarowane": [LEV]}
BASE = "bez pozycji traderów"


def z_scores(panel: pd.DataFrame) -> pd.DataFrame:
    """z-score tych samych przekształceń co w src.divergence.index (log, średnia 7 dni, okno 365 dni wstecz)."""
    from src.divergence.index import _transform, rolling_z
    dates = panel["date"]
    out = {TOP: rolling_z(_transform(panel["top_pos_ls"].astype(float), "log", dates)),
           LEV: rolling_z(_transform(panel["cot_levfund_net_pct"].astype(float).ffill(limit=4), "level", dates))}
    for s in (CM, ETH):
        x = pd.read_parquet(path(s)).set_index("date")["top_pos_ls"].reindex(dates).reset_index(drop=True)
        out[s] = rolling_z(_transform(x, "log", dates))
    return pd.DataFrame(out).set_index(pd.DatetimeIndex(dates))


def core(panel: pd.DataFrame, Z: pd.DataFrame, use: list[str]) -> pd.DataFrame:
    """Indeksy warstw; w warstwie wielorybów miejsce top_pos_ls zajmuje średnia dostępnych z-score'ów z `use`."""
    from src.divergence.index import layer_components
    comps = layer_components(panel)
    w = comps["wieloryby"].drop(columns=["top_pos_ls"])
    if use:
        w["pozycje"] = Z[use].mean(axis=1).to_numpy()
    comps["wieloryby"] = w
    I = pd.DataFrame({k: z.mean(axis=1).where(z.notna().sum(axis=1) >= 2) for k, z in comps.items()})
    g = ["tlum", "wieloryby", "instytucje"]
    I["div_rozrzut"] = I[g].std(axis=1, ddof=0).where(I[g].notna().all(axis=1))
    return I


def h4(I: pd.DataFrame, F: pd.DataFrame, start: pd.Timestamp) -> dict:
    from statsmodels.regression.linear_model import OLS
    from statsmodels.tools import add_constant
    ctl = ["rv_d", "rv_w", "rv_m", "ret_past30"]
    d = F[["rv_fwd30"] + ctl].join(I["div_rozrzut"]).loc[start:].dropna()
    x = d[["div_rozrzut"] + ctl].copy()
    x["div_rozrzut"] = (x["div_rozrzut"] - x["div_rozrzut"].mean()) / x["div_rozrzut"].std()
    r = OLS(d["rv_fwd30"], add_constant(x)).fit(cov_type="HAC", cov_kwds={"maxlags": 30})
    return {"beta": float(r.params["div_rozrzut"]), "t": float(r.tvalues["div_rozrzut"]), "n": int(r.nobs)}


def main() -> None:
    from scipy.stats import norm
    from src.divergence.index import build_index, future_targets
    from src.regimes.evaluation import diebold_mariano
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    t0 = time.time()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    Z = z_scores(panel)
    cores = {v: core(panel, Z, u) for v, u in VARIANTS.items()}
    chk = build_index(panel).set_index("date")[V.CORE]
    print("Kontrola: indeksy obecnego modelu odtworzone, maks. różnica", float((cores["BTCUSDT (obecny model)"][V.CORE] - chk).abs().max().max()))
    data = _data()
    X = data[0]
    old = pd.read_parquet(VAR_ES)
    ref = {lv: s[REF].dropna() for lv, s in _losses(old[old["model"] == REF]).items()}
    res = dict(zip(cores, Parallel(n_jobs=a.jobs)(delayed(forecasts)(I.reindex(X.index)[V.CORE], list(V.CORE), data) for I in cores.values())))
    rows = [{"wariant": v, "okres": p, **s} for v, D in res.items() for p, s in summary(D, ref).items()]
    # zysk ponad model bez pozycji traderów (te same dni, ten sam mianownik)
    J = {v: joint(D, ref, PERIODS["po ETF"])[TAIL] for v, D in res.items()}
    over = []
    for v in VARIANTS:
        if v != BASE:
            t = diebold_mariano(J[v], J[BASE])
            over.append({"wariant": v, "zmiana_pct_vs_bez": 100 * (J[v] - J[BASE]).mean(), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"]))})
    F = future_targets(panel).set_index("date")
    first = Z[[TOP, ETH]].dropna().index.min()
    h4rows = [{"wariant": v, "od": f"{s:%Y-%m-%d}", **h4(I, F, s)} for v, I in cores.items() for s in (first, ETF)]
    zz = Z[[TOP, CM, ETH, LEV]].loc[first:]
    corr, dcorr = zz.corr(), zz.diff(7).corr()
    json.dump({"h8": rows, "vs_bez": over, "h4": h4rows, "korelacje_z": corr.to_dict(), "korelacje_zmian_7d": dcorr.to_dict(),
               "wspolna_proba_od": f"{first:%Y-%m-%d}"}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.set_option("display.width", 200)
    print("Pokrycie z-score od 2024-01-11:", Z.loc[ETF:].notna().mean().round(3).to_dict(), " wspólna próba od", f"{first:%Y-%m-%d}")
    print(corr.round(2).to_string()); print("zmiany 7-dniowe:"); print(dcorr.round(2).to_string())
    T = pd.DataFrame(rows)
    print(T.pivot(index="wariant", columns="okres", values="zmiana_pct").loc[list(VARIANTS)].round(2).to_string())
    print(T[T["okres"] == "po ETF"][["wariant", "zmiana_pct", "t", "p_jednostronne"]].round(3).to_string(index=False))
    print("Ponad model bez pozycji traderów, po ETF:"); print(pd.DataFrame(over).round(3).to_string(index=False))
    print(pd.DataFrame(h4rows).round(3).to_string(index=False))
    print(f"Gotowe: {time.time() - t0:.0f} s -> {OUT}")


if __name__ == "__main__":
    main()
