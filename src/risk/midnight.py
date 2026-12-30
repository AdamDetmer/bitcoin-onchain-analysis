"""Zagadka północy: czy efekt H8 o 00:00 UTC naprawdę różni się od innych godzin i czy siedzi w pierwszych minutach doby (pomysły VI-1 i VI-2).

Znane przed uruchomieniem (src.risk.measure_checks --hours): północ -2,0%, średnia z 12 parzystych godzin -0,7%, na samej Binance północ -1,6%.

OPIS, nie nowy test H8 (nie trafia do rejestru testów głównych). Reguły zapisane przed uruchomieniem (30.12.2026), strata łączna FZ0, po 11.01.2024:
  A. Mapa 24 godzin, wszystkie doby z cen Binance (północ też, żeby źródło ceny nie mieszało się z godziną; dane o północy z tego samego dnia,
     o godzinie g > 0 opóźnione o g godzin). "Igła", gdy średnia z 23:00 i 01:00 jest mniejsza niż połowa północy; inaczej "pasmo".
  B. Czy północ jest wyjątkowa: różnica (dzienna przewaga o północy - średnia dzienna przewaga z pozostałych 23 godzin), test DUSTRONNY z błędem HAC.
     Gdy p >= 0,05, nie ma dowodu, że północ różni się od reszty, i najlepszą oceną efektu jest średnia ze wszystkich godzin.
     Dodatkowo: jak często godzina wybrana losowo z 24 wypada od średniej tak daleko jak północ (udział godzin).
  C. Pierwsze minuty: ta sama prognoza o północy, ale zwrot liczony dopiero od 00:15, 01:00 albo 02:00 do końca doby (model uczony na tym samym,
     skróconym zwrocie). "Efekt siedzi w pierwszej godzinie", gdy bez niej zostaje mniej niż połowa.
  D. Ile dni robi wynik: udział sumy przewagi z 10 najlepszych dni o północy i przewaga tych samych dni przy dobie kończącej się o 02:00.

Poprawka po pierwszym uruchomieniu (30.12.2026): doba kończąca się o północy była oznaczona następnym dniem, więc północ i część C były liczone
na źle zestawionych danych (wyszło -1,0% zamiast znanych -1,6% z src.risk.price_source). Godziny 1-23 i reguły bez zmian. Kontrola: północ na
Binance musi się zgadzać z price_source.

Uruchomienie z katalogu głównego repo (CPU, ok. 3-5 min):
    python -m src.risk.midnight [--jobs 5]
Wynik: data/processed/risk/midnight.json
"""
from __future__ import annotations

import argparse
import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.stats import norm

warnings.filterwarnings("ignore")
ETF = "2024-01-11"


def _panel(kind: str, x: int) -> pd.DataFrame:
    from src.risk.measure_checks import CANDLE, PANEL, lagged, ny_days
    p = pd.read_parquet(PANEL).sort_values("date").reset_index(drop=True)
    if kind == "praca":
        return p
    N = ny_days(x if kind == "godzina" else 0)
    if kind == "skrot" or x == 0:
        N = N.shift(-1, freq="D")                                      # ny_days oznacza dobę dniem końca; przy północy to już następny dzień
    if kind == "godzina" and x > 0:
        return lagged(p, N)
    if kind == "skrot":                                                # zwrot od x minut po północy do końca doby
        k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"]).set_index("ts")["close"].sort_index()
        k.index = k.index + pd.Timedelta(minutes=5)                    # czas zamknięcia świecy
        a = k[(k.index.hour * 60 + k.index.minute) == x]
        a.index = a.index.normalize()
        b = k[(k.index.hour == 0) & (k.index.minute == 0)]
        b.index = b.index.normalize() - pd.Timedelta(days=1)
        N = N.assign(skrot=np.log(b / a))
    q = p.set_index("date").asfreq("D")
    q[CANDLE] = N.reindex(q.index)[CANDLE]
    if kind == "skrot":
        q["cel_skrot"] = N["skrot"].reindex(q.index)
    return q.rename_axis("date").reset_index()


def job(kind: str, x: int) -> tuple:
    import src.risk.measure_checks as M
    p = _panel(kind, x)
    if kind != "skrot":
        n, S, d = M.run(f"{kind} {x}", p, None, None, True)
        return kind, x, S["po ETF"], d
    # model i zmienne jak o północy; tylko zwrot, dla którego liczymy VaR i ES, jest skrócony
    import src.risk.var_es as V
    from src.forecast.features import build
    from src.forecast.models import OLS
    from src.risk.anatomy import PERIODS, joint, summary
    from src.risk.long_eval import REF
    from src.risk.placebo import SCALE, TAIL, _losses
    X, groups, T = build(p)
    X, y1 = X.replace([np.inf, -np.inf], np.nan), T["y1"].replace([np.inf, -np.inf], np.nan)
    rn = (100 * p.set_index("date")["cel_skrot"]).shift(-1).reindex(X.index)
    refits = list(pd.date_range(V.OOS_START, X.index.max(), freq="MS"))
    V._vol_specs = lambda g: {REF: lambda: OLS(g["har"] + g["rynek"]), SCALE: lambda: OLS(g["har"] + g["rynek"] + V.CORE)}
    V.TAIL_MODELS = {SCALE: TAIL}
    D = pd.concat([f for R, Rn in zip(refits, refits[1:] + [X.index.max() + pd.Timedelta(days=1)]) for f in V._vol_step(X, groups, y1, rn, R, Rn)]).dropna(subset=["r"])
    ref = {lv: s[REF].dropna() for lv, s in _losses(D[D["model"] == REF]).items()}
    J = joint(D[D["model"] != REF], ref, PERIODS["po ETF"])
    return kind, x, summary(D[D["model"] != REF], ref)["po ETF"], J[TAIL] - J[REF]


def main() -> None:
    from src.regimes.evaluation import diebold_mariano
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=5)
    a = ap.parse_args()
    todo = [("praca", 0)] + [("godzina", h) for h in range(24)] + [("skrot", m) for m in (15, 60, 120)]
    res = Parallel(n_jobs=a.jobs)(delayed(job)(*t) for t in todo)
    R = pd.DataFrame([{"rodzaj": k, "x": x, **s} for k, x, s, _ in res])
    print(R.round(3).to_string(index=False))
    d = pd.concat({x: s for k, x, _, s in res if k == "godzina"}, axis=1).loc[ETF:].dropna()
    m, rest = d.mean() * 100, d.drop(columns=0).mean(axis=1)

    def dm(s):
        t = diebold_mariano(s, 0 * s)["DM"]
        return {"srednia_pct": 100 * float(s.mean()), "t": float(t), "p_dwustronne": float(2 * norm.sf(abs(t))), "p_jednostronne": float(norm.cdf(t)), "n": len(s)}
    G = R[R["rodzaj"] == "godzina"].set_index("x")["zmiana_pct"]
    top = d[0].sort_values().index[:10]
    cut = R[R["rodzaj"] == "skrot"].set_index("x")["zmiana_pct"]
    out = {"tests": R.to_dict("records"),
           "A": {"polnoc_binance": float(G[0]), "sasiedzi": float((G[1] + G[23]) / 2), "igla": bool((G[1] + G[23]) / 2 > G[0] / 2), "mediana_24": float(G.median()), "ujemnych": int((G < 0).sum())},
           "B": {"polnoc_minus_reszta": dm(d[0] - rest), "srednia_24": dm(d.mean(axis=1)), "bez_polnocy": dm(rest),
                 "udzial_godzin_tak_daleko": float((abs(m - m.mean()) >= abs(m[0] - m.mean())).mean()), "srednia_korelacja_godzin": float(d.corr().where(~np.eye(24, dtype=bool)).stack().mean())},
           "C": {str(k): float(v) for k, v in cut.items()} | {"w_pierwszej_godzinie": bool(cut[60] > G[0] / 2)},
           "D": {"udzial_10_dni": float(d.loc[top, 0].sum() / d[0].sum()), "te_same_dni_polnoc_pct": float(100 * d.loc[top, 0].mean()), "te_same_dni_o_2_pct": float(100 * d.loc[top, 2].mean()),
                 "dni": [f"{t:%Y-%m-%d}" for t in top]}}
    print(json.dumps({k: v for k, v in out.items() if k != "tests"}, ensure_ascii=False, indent=1))
    json.dump(out, open(os.path.join("data", "processed", "risk", "midnight.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
