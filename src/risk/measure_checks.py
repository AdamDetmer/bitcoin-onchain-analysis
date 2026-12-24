"""Czy wynik H8 zależy od sposobu liczenia zmienności i od godziny końca doby (pomysły IV-21 i IV-22).

Miary zmienności (IV-21, dane: src.market.rv_measures). Podmieniamy wariancję w zmiennych HAR i w celu; reszta modelu bez zmian. Zwrot, dla
którego liczymy VaR i ES, zostaje z Binance, a w wariancie Coinbase jest z Coinbase (BTC w USD, koniec doby UTC).

Godzina końca doby (IV-22). Doba nowojorska: od 16:00 do 16:00 czasu Nowego Jorku (moment wyceny ETF-ów). Zwroty, wariancję, zakres i wolumen
liczymy od nowa ze świec 5-minutowych. Dane z innych źródeł mają dobę UTC, która kończy się 3-4 godziny PÓŹNIEJ niż doba nowojorska, więc do
prognozy na kolejną dobę wolno użyć tylko wartości z poprzedniego dnia UTC. Dlatego są trzy wersje:
  UTC               - jak w pracy;
  UTC, opóźnione    - doba UTC, ale dane spoza świec opóźnione o dzień (oddziela skutek opóźnienia od skutku godziny);
  Nowy Jork 16:00   - doba nowojorska, dane spoza świec opóźnione o dzień.
W każdej wersji H8 porównujemy z HAR + rynek z tej samej wersji (ten sam cel i te same dane).

USTALONE PRZED URUCHOMIENIEM (24.12.2026), łączna strata FZ0, po 11.01.2024, DM jednostronny:
  - IV-21: wynik "nie zależy od miary", gdy H8 jest lepsza od HAR + rynek we wszystkich pięciu wariantach, a zysk to co najmniej połowa obecnego;
  - IV-22, test główny: H8 vs HAR + rynek w dobie nowojorskiej; efekt "nie zależy od godziny", gdy p < 0,05;
    pomocniczo wersja UTC z opóźnieniem: gdy i ona traci efekt, przyczyną jest świeżość danych, a nie godzina.

DODANE PO OBEJRZENIU WYNIKU (24.12.2026; w dobie nowojorskiej zysk spadł do -0,5%, p = 0,14): --hours liczy to samo dla doby kończącej się o
każdej parzystej godzinie UTC. Doba kończąca się o godzinie g dnia t zna dane z innych źródeł do dnia t-1, czyli opóźnione o g godzin (przy g = 0
to wersja z pracy). Reguła zapisana przed tym uruchomieniem: uczciwą oceną efektu jest mediana po godzinach, a nie wynik dla północy; efekt
"zależy od wyboru godziny", gdy mniej niż połowa godzin ma p < 0,05 albo mediana jest mniejsza niż połowa wyniku z północy.
Test łączny: średnia strat ze wszystkich godzin (dzień po dniu), DM jednostronny.

Uruchomienie z katalogu głównego repo (CPU, ok. 3 min):
    python -m src.risk.measure_checks [--jobs 6]
    python -m src.risk.measure_checks --hours [--jobs 6]
Wynik: data/processed/risk/measure_checks.json, day_end_hours.json
"""
from __future__ import annotations

import argparse
import json
import os
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.forecast.features import build
from src.risk.anatomy import PERIODS, joint, summary
from src.risk.long_eval import REF
from src.risk.placebo import SCALE, TAIL, _losses

warnings.filterwarnings("ignore")
PANEL = "data/processed/sentiment_panel.parquet"
MEAS = {"rv_1m": "1 min", "rv_15m": "15 min", "rv_60m": "60 min", "rk_5m": "realized kernel", "rv_60m_cb": "60 min, Coinbase"}
CANDLE = ["log_return", "price", "high", "low", "range_vol", "total_volume", "rv", "rv_bv"]
KNOWN_AHEAD = ["release_any"]


def ny_days(utc_hour: int | None = None) -> pd.DataFrame:
    """Doba nowojorska oznaczona datą, w której się kończy (16:00 w Nowym Jorku); z `utc_hour` - doba kończąca się o tej godzinie UTC."""
    k = pd.read_parquet("data/raw/market/btc_5m.parquet").set_index("ts").sort_index()
    ny = k.index.tz_localize("UTC").tz_convert("America/New_York").tz_localize(None)
    d = pd.DatetimeIndex((ny + pd.Timedelta(hours=8)).normalize())                # 16:00 -> północ kolejnego dnia
    if utc_hour is not None:
        d = pd.DatetimeIndex((k.index + pd.Timedelta(hours=24 - utc_hour)).normalize())
    r = np.log(k["close"]).diff()
    r[k.index.to_series().diff() != pd.Timedelta(minutes=5)] = np.nan
    a, day = r.abs(), pd.Series(d, index=k.index)
    g = pd.DataFrame({"r2": r ** 2, "bv": (a * a.shift()).where(day == day.shift()), "ok": r.notna(), "h": k["high"], "l": k["low"], "c": k["close"], "v": k["volume_usdt"]}).groupby(d)
    n = g["ok"].sum()
    o = pd.DataFrame({"rv": np.sqrt(g["r2"].sum()), "rv_bv": np.sqrt(np.pi / 2 * g["bv"].sum()), "high": g["h"].max(), "low": g["l"].min(), "price": g["c"].last(), "total_volume": g["v"].sum()})
    o.loc[n < 258, ["rv", "rv_bv"]] = np.nan                                     # doba ze zmianą czasu ma 23 godziny
    o["range_vol"], o["log_return"] = np.log(o["high"] / o["low"]), np.log(o["price"]).diff()
    return o.iloc[1:-1]


def lagged(p: pd.DataFrame, candles: pd.DataFrame | None = None) -> pd.DataFrame:
    q = p.set_index("date").asfreq("D")
    keep = [c for c in CANDLE + KNOWN_AHEAD if c in q]
    out = q.shift(1)
    out[keep] = q[keep]
    if candles is not None:
        out[CANDLE] = candles.reindex(out.index)[CANDLE]
    return out.rename_axis("date").reset_index()


def run(name: str, panel: pd.DataFrame, meas: pd.DataFrame | None = None, col: str | None = None, diffs: bool = False) -> tuple:
    from src.forecast.models import OLS
    X, groups, T = build(panel)
    r = 100 * panel.set_index("date").sort_index()["log_return"]
    y1 = T["y1"]
    if col:
        v = (100 * meas[col]) ** 2
        v = v.reindex(pd.date_range(v.index.min(), v.index.max()))
        for c, w, m in (("har_d", 1, 1), ("har_w", 7, 5), ("har_m", 30, 20)):
            X[c] = np.log(v.rolling(w, min_periods=m).mean()).reindex(X.index)
        y1 = np.log(v.shift(-1)).reindex(X.index)
        if col.endswith("_cb"):
            r = 100 * meas["r_cb"]
    X, y1 = X.replace([np.inf, -np.inf], np.nan), y1.replace([np.inf, -np.inf], np.nan)
    rn = r.shift(-1).reindex(X.index)
    refits = list(pd.date_range(V.OOS_START, X.index.max(), freq="MS"))
    V._vol_specs = lambda g: {REF: lambda: OLS(g["har"] + g["rynek"]), SCALE: lambda: OLS(g["har"] + g["rynek"] + V.CORE)}
    V.TAIL_MODELS = {SCALE: TAIL}
    D = pd.concat([f for R, Rn in zip(refits, refits[1:] + [X.index.max() + pd.Timedelta(days=1)]) for f in V._vol_step(X, groups, y1, rn, R, Rn)]).dropna(subset=["r"])
    ref = {lv: s[REF].dropna() for lv, s in _losses(D[D["model"] == REF]).items()}
    lay = {"skala": summary(D[D["model"] != REF].replace({"model": {TAIL: "x", SCALE: TAIL}}), ref)["po ETF"]["zmiana_pct"]}
    g = D[(D["model"] == TAIL) & (D["date"] >= "2024-01-11")]
    if diffs:
        J = joint(D[D["model"] != REF], ref, PERIODS["po ETF"])
        return name, summary(D[D["model"] != REF], ref), J[TAIL] - J[REF]
    return name, summary(D[D["model"] != REF], ref), lay | {"przekroczenia_5pct": 100 * float((g["r"] <= g["VaR0.05"]).mean()), "sd_zwrotu": float(g["r"].std())}


def hours(jobs: int) -> None:
    from scipy.stats import norm
    from src.regimes.evaluation import diebold_mariano
    from src.risk.measure_checks import run as _run
    p = pd.read_parquet(PANEL).sort_values("date").reset_index(drop=True)
    H = list(range(2, 24, 2))
    res = Parallel(n_jobs=jobs)(delayed(_run)(*j, None, None, True) for j in [(0, p)] + [(h, lagged(p, ny_days(h))) for h in H])
    rows = [{"godzina_utc": h, "okres": per, **s} for h, S, _ in res for per, s in S.items()]
    e = pd.DataFrame(rows).pivot(index="godzina_utc", columns="okres", values=["zmiana_pct", "p_jednostronne"])
    d = pd.concat({h: x for h, _, x in res}, axis=1)
    avg = d.mean(axis=1, skipna=True)[d.notna().sum(axis=1) >= 10]
    t = diebold_mariano(avg, 0 * avg)
    z, pv = e["zmiana_pct"]["po ETF"], e["p_jednostronne"]["po ETF"]
    out = {"tests": rows, "mediana": float(z.median()), "min": float(z.min()), "max": float(z.max()), "godziny_p005": int((pv < .05).sum()), "godziny": len(z), "polnoc": float(z[0]),
           "laczny": {"zmiana_pct": 100 * float(avg.mean()), "t": t["DM"], "p_jednostronne": float(norm.cdf(t["DM"])), "n": len(avg)}}
    print(e.round(3).to_string()); print({k: v for k, v in out.items() if k != "tests"})
    json.dump(out, open(os.path.join("data", "processed", "risk", "day_end_hours.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


def main() -> None:
    from src.risk.measure_checks import run as _run
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--hours", action="store_true")
    a = ap.parse_args()
    if a.hours:
        return hours(a.jobs)
    p = pd.read_parquet(PANEL).sort_values("date").reset_index(drop=True)
    M, N = pd.read_parquet("data/raw/market/rv_measures_daily.parquet").set_index("date"), ny_days()
    q = p.set_index("date")
    print("doba nowojorska: dni", N["rv"].notna().sum(), "| mediana rv NY/UTC:", round(float((N["rv"] / q["rv"]).median()), 3), "| korelacja zwrotów z UTC:", round(float(N["log_return"].corr(q["log_return"])), 3))
    jobs = [("UTC, 5 min (praca)", p, None, None)] + [(f"RV: {n}", p, M, c) for c, n in MEAS.items()] + [("UTC, dane opóźnione", lagged(p), None, None), ("Nowy Jork 16:00", lagged(p, N), None, None)]
    res = Parallel(n_jobs=a.jobs)(delayed(_run)(*j) for j in jobs)
    rows = [{"wariant": n, "okres": per, **s, **(e if per == "po ETF" else {})} for n, S, e in res for per, s in S.items()]
    pd.set_option("display.width", 200)
    print(pd.DataFrame(rows).round(3).to_string(index=False))
    json.dump({"tests": rows}, open(os.path.join("data", "processed", "risk", "measure_checks.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
