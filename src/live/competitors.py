"""Modele dodatkowe w teście na żywo: rywale H8 zapisywani codziennie obok niej (pomysł IV-27).

Test główny z prerejestracji się nie zmienia. Te modele to analizy dodatkowe, dopisane 24.12.2026 przed obejrzeniem jakiejkolwiek
oceny na żywo, bo na danych historycznych (notebook 13) pierwszy dorównuje H8, a drugi poprawia model bazowy:
  - OPT:     same opcje Deribit - kwantyle z krótkich opcji (Breeden-Litzenberger) razy stały mnożnik z próby uczącej;
  - STRONG:  HAR + rynek z miarami ze świec 5-minutowych (HARQ, ujemna semiwariancja, skoki), stały ogon;
  - STRONG_T: to samo z ogonem zależnym od nastrojów czterech warstw;
  - CDD_OPT: HAR + rynek z ogonem zależnym tylko od CDD, skośności opcji i put/call (uproszczona wersja
    notebooka 14). Na danych historycznych po ETF-ach nie daje zysku (+0,1%, src.risk.option_parts): zostaje jako kontrola, że CDD i opcje
    same, bez pozostałych miar, nie wystarczają.
  - H8 v2 i jej odniesienie bez nastrojów (src.live.h8v2, osobna prerejestracja PREREJESTRACJA_H8v2.md), dopisane 25.12.2026.
Wszystkie tylko dla horyzontu 1 dnia, kod taki jak w src.risk.option_tail i src.risk.stronger_base.
Błąd tutaj nie blokuje prognoz głównych: wtedy tych modeli po prostu nie ma we wpisie z danego dnia.

    python -m src.live.competitors --seed        # raz na komputerze: pliki startowe z pełnej historii
    python -m src.live.competitors --check 2026-12-10   # zgodność z wersją historyczną
"""
from __future__ import annotations

import argparse
import os

import numpy as np
import pandas as pd

INTRADAY = os.path.join("data", "raw", "market", "btc_intraday_daily.parquet")
DENSITY = os.path.join("data", "raw", "market", "option_density_daily.parquet")
OPT, STRONG, STRONG_T = "Same opcje (skalibrowane)", "HAR+ (świece 5 min) + rynek", "HAR+ (świece 5 min) + rynek, ogon zależny od nastrojów"
CDD_OPT = "HAR + rynek, ogon zależny od CDD i opcji"
CDD_OPT_COLS = ["z_cdd", "z_skew_25d", "z_pc_ratio_log"]
DAYS_BACK = 3


def update_intraday() -> None:
    from src.market.binance_klines import MIN_OBS, _archive_day, _rest_day
    from src.risk.stronger_base import intraday_features
    old = pd.read_parquet(INTRADAY)
    last = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    first = min(old["date"].max() + pd.Timedelta(days=1), last - pd.Timedelta(days=DAYS_BACK - 1))
    k = []
    for d in pd.date_range(first - pd.Timedelta(days=1), last):
        a = _archive_day(d)
        k.append(a if a is not None and len(a) >= MIN_OBS else _rest_day(d))
    new = intraday_features(pd.concat(k).drop_duplicates("ts").sort_values("ts")).rename_axis("date").reset_index()
    pd.concat([old[old["date"] < first], new[new["date"] >= first]]).drop(columns="rsneg_w").to_parquet(INTRADAY, index=False)


def update_density() -> None:
    from src.market.deribit_iv_history import fetch_day_trades
    from src.risk.option_tail import smile_from_trades
    old = pd.read_parquet(DENSITY)
    last = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    first = min(old["date"].max() + pd.Timedelta(days=1), last)
    new = pd.DataFrame([smile_from_trades(d, fetch_day_trades(d)) for d in pd.date_range(first, last)])
    pd.concat([old[old["date"] < first], new], ignore_index=True).to_parquet(DENSITY, index=False)


def main() -> None:
    """Krok aktualizacji danych (src.live.ci_update)."""
    update_intraday()
    update_density()
    print(f"Rywale H8: miary ze świec do {pd.read_parquet(INTRADAY)['date'].max():%Y-%m-%d}, opcje do {pd.read_parquet(DENSITY)['date'].max():%Y-%m-%d}")


def forecasts(X: pd.DataFrame, groups: dict, y1: pd.Series, rn: pd.Series, R: pd.Timestamp, Rn: pd.Timestamp) -> list[pd.DataFrame]:
    """Prognozy na dni [R, Rn) z modeli uczonych na dniach sprzed R (jak src.risk.var_es._vol_step)."""
    import src.risk.var_es as V
    from src.forecast.models import OLS
    from src.risk.option_tail import step
    from src.risk.stronger_base import STRONG as EXTRA
    base, core, X = groups["har"] + groups["rynek"], list(V.CORE), X.copy()
    out = []
    if os.path.exists(DENSITY):
        O = pd.read_parquet(DENSITY).set_index("date").sort_index().reindex(X.index).ffill(limit=3)
        o = step(X, base, {CDD_OPT: CDD_OPT_COLS}, y1, rn, O, R, Rn)
        out += [f.assign(model=f["model"].replace({"opcje skalibrowane": OPT})) for f in o]
    if os.path.exists(INTRADAY):
        F = pd.read_parquet(INTRADAY).set_index("date").asfreq("D")
        F["rsneg_w"] = F["rsneg_d"].rolling(7, min_periods=5).mean()
        for c in F:
            X[c] = F[c].reindex(X.index)
        X["q_x_har"] = X["q_d"] * X["har_d"]
        old = V._vol_specs, V.TAIL_MODELS, V.CORE
        V._vol_specs, V.TAIL_MODELS, V.CORE = (lambda g: {STRONG: lambda: OLS(base + EXTRA)}), {STRONG: STRONG_T}, core
        try:
            out += V._vol_step(X, groups, y1, rn, R, Rn)
        finally:
            V._vol_specs, V.TAIL_MODELS, V.CORE = old
    try:                                    # H8 v2 osobno: jej błąd nie usuwa pozostałych rywali
        from src.live import h8v2
        out += h8v2.forecasts(X[list(dict.fromkeys(base + core))], groups, y1, rn, R, Rn)
    except Exception as exc:                # noqa: BLE001
        print(f"H8 v2 pominięta: {type(exc).__name__}: {str(exc)[:200]}")
    num = [c for c in out[0] if c[:2] in ("Va", "ES")] if out else []
    return [f[np.isfinite(f[num]).all(axis=1)] for f in out]


def seed() -> None:
    from src.risk.stronger_base import intraday_features
    intraday_features().drop(columns="rsneg_w").rename_axis("date").reset_index().to_parquet(INTRADAY, index=False)
    pd.read_parquet(os.path.join("data", "processed", "risk", "option_density.parquet")).to_parquet(DENSITY, index=False)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", action="store_true")
    ap.add_argument("--check")
    a = ap.parse_args()
    if a.seed:
        seed()
    elif a.check:
        from src.risk.placebo import _data
        X, groups, y1, rn, *_ = _data()
        R = pd.Timestamp(a.check)
        for f in forecasts(X.loc[:R - pd.Timedelta(days=1)], groups, y1.loc[:R - pd.Timedelta(days=1)], rn.loc[:R - pd.Timedelta(days=1)], R, R + pd.Timedelta(days=1)):
            print(f.round(3).to_string(index=False))
    else:
        main()
