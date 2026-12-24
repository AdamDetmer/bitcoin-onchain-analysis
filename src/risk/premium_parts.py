"""H8 - co naprawdę mierzy premia Coinbase: popyt z USA czy odchylenie USDT od dolara (pomysł IV-4), sesja czy noc (IV-5).

Premia Coinbase to jedna z dwóch miar, bez których H8 traci ponad połowę zysku (src.risk.anatomy). Porównuje cenę w USD z ceną w USDT,
więc gdy USDT kosztuje 0,995 USD, premia spada o 0,5% bez udziału amerykańskich inwestorów. Podmieniamy tę jedną miarę w indeksie instytucji
i powtarzamy całą procedurę H8 (uczenie co miesiąc od 01.2021). Wszystko liczone z godzin: cena Coinbase i Binance o tej samej godzinie.

Warianty premii:
  bez USDT    - cena Binance przeliczona na dolary kursem USDT/USD (src.market.usdt_rate; przed 27.11.2018 premia surowa),
  sam USDT    - tylko odchylenie USDT od dolara (ze znakiem, z jakim wchodzi do premii surowej),
  sesja USA   - premia bez USDT, godziny 9-16 w Nowym Jorku, dni robocze,
  poza sesją  - premia bez USDT, wszystkie pozostałe godziny.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - statystyka jak w src.risk.anatomy: zmiana łącznej straty FZ0 vs HAR + rynek po 11.01.2024, DM jednostronny;
  - "wkład premii" = wynik bez tej miary minus wynik pełnego modelu; popyt z USA uznajemy za potwierdzony, gdy wariant "bez USDT" zachowuje
    co najmniej połowę wkładu, a "sam USDT" zachowuje mniej niż połowę;
  - sesja albo noc "niesie sygnał", gdy jej wariant zachowuje co najmniej połowę wkładu, a drugi nie; w innym razie: nierozstrzygnięte;
  - POPRAWKA DANYCH po pierwszym przebiegu (24.12.2026): kurs USDT z Bitfinexu dodawał szum (premia "bez USDT" wahała się mocniej niż
    surowa, korelacja z kursem -0,80), więc od 05.2021 kurs pochodzi z Coinbase. Wariant z Bitfinexem zostaje w tabeli; reguły bez zmian;
  - test pomocniczy: DM dwustronny wariant vs pełny model. Model z prerejestracji się nie zmienia.

Uruchomienie z katalogu głównego repo (CPU):
    python -m src.risk.premium_parts [--jobs 6]
Wynik: data/processed/risk/premium_parts.json, premium_variants.parquet
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

import src.risk.var_es as V
from src.divergence.index import build_index
from src.risk.anatomy import PERIODS, forecasts, joint, summary
from src.risk.long_eval import REF, VAR_ES
from src.risk.placebo import TAIL, _data, _losses

OUT = os.path.join("data", "processed", "risk")
RAW = os.path.join("data", "raw", "market")
COL = "coinbase_premium_pct"


def premia() -> pd.DataFrame:
    """Dzienne warianty premii Coinbase (w %), z godzin; dzień ważny przy co najmniej 20 godzinach (sesja: co najmniej 5)."""
    h = pd.read_parquet(os.path.join(RAW, "coinbase_hourly.parquet"))[["ts", "close"]].merge(
        pd.read_parquet(os.path.join(RAW, "btc_price_hourly.parquet"))[["ts", "close"]], on="ts", suffixes=("_cb", "_bn")).set_index("ts").sort_index()
    U = pd.read_parquet(os.path.join(RAW, "usdt_usd_hourly.parquet")).set_index("ts")
    U = U.reindex(h.index.union(U.index)).ffill(limit=24).reindex(h.index)
    h["u"] = U["usdt_usd"]
    h["surowa"] = 100 * (h["close_cb"] / h["close_bn"] - 1)
    h["bez USDT"] = (100 * (h["close_cb"] / (h["close_bn"] * h["u"]) - 1)).fillna(h["surowa"])
    h["bitfinex"] = (100 * (h["close_cb"] / (h["close_bn"] * U["bitfinex"]) - 1)).fillna(h["surowa"])
    h["sam USDT"] = 100 * (h["u"] - 1)
    ny = h.index.tz_localize("UTC").tz_convert("America/New_York")
    ses = (ny.hour >= 9) & (ny.hour < 16) & (ny.dayofweek < 5)
    day = h.index.normalize()
    agg = lambda s, m: s.groupby(day[:len(s)] if len(s) == len(day) else s.index.normalize()).agg(["mean", "size"]).pipe(lambda g: g["mean"].where(g["size"] >= m))
    return pd.DataFrame({"surowa": agg(h["surowa"], 20), "bez USDT": agg(h["bez USDT"], 20), "sam USDT": agg(h["sam USDT"], 20), "bez USDT (Bitfinex)": agg(h["bitfinex"], 20),
                         "sesja USA": agg(h.loc[ses, "bez USDT"], 5), "poza sesją": agg(h.loc[~ses, "bez USDT"], 12)})


def swap(panel: pd.DataFrame, col: str, s: pd.Series) -> pd.DataFrame:
    """Panel z jedną miarą zastąpioną inną; zwraca indeksy warstw (V.CORE)."""
    p = panel.copy()
    p[col] = s.reindex(pd.DatetimeIndex(p["date"])).to_numpy()
    return build_index(p).set_index("date")[list(V.CORE)]


def compare(variants: dict[str, tuple], jobs: int) -> tuple[pd.DataFrame, list, dict, dict]:
    """Wspólne dla analiz "podmień jedną miarę": prognozy, wynik vs HAR + rynek i vs pełny model."""
    from src.regimes.evaluation import diebold_mariano
    data = _data()
    X = data[0]
    variants = {k: (c.reindex(X.index)[cols], cols) for k, (c, cols) in variants.items()}
    old = pd.read_parquet(VAR_ES)
    ref = {lv: s[REF].dropna() for lv, s in _losses(old[old["model"] == REF]).items()}
    D = dict(zip(variants, Parallel(n_jobs=jobs)(delayed(forecasts)(c, k, data) for c, k in variants.values())))
    rows = [{"wariant": v, "okres": per, **s} for v, d in D.items() for per, s in summary(d, ref).items()]
    full = next(iter(D))
    J = {v: joint(d, ref, PERIODS["po ETF"])[TAIL] for v, d in D.items()}
    vs = []
    for v in list(D)[1:]:
        j = pd.concat([J[v], J[full]], axis=1, keys=["a", "b"]).dropna()
        t = diebold_mariano(j["a"], j["b"])
        vs.append({"wariant": v, "vs": full, "zmiana_pct": 100 * float(j["a"].mean() / j["b"].mean() - 1), "p_dwustronne": float(t["p"]), "n": len(j)})
    return pd.DataFrame(rows), vs, D, ref


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    P = premia()
    P.rename_axis("date").to_parquet(os.path.join(OUT, "premium_variants.parquet"))
    raw = panel.set_index("date")[COL]
    print("kontrola: premia surowa tu vs panel, maks. różnica", float((P["surowa"] - raw).abs().max()))
    print("korelacje dzienne po ETF:\n", P.loc["2024-01-11":].corr().round(2).to_string(), "\nodch. std po ETF:", P.loc["2024-01-11":].std().round(4).to_dict())
    CORE = list(V.CORE)
    from src.risk.robust_layers import core_without
    variants = {"pełny model": (build_index(panel).set_index("date")[CORE], CORE), "bez premii": (core_without(panel, "instytucje", COL)[CORE], CORE)}
    variants |= {c: (swap(panel, COL, P[c]), CORE) for c in P.columns if c != "surowa"}
    T, vs, _, _ = compare(variants, a.jobs)
    e = T[T["okres"] == "po ETF"].set_index("wariant")["zmiana_pct"]
    share = {v: float((e["bez premii"] - e[v]) / (e["bez premii"] - e["pełny model"])) for v in e.index if v not in ("pełny model", "bez premii")}
    pd.set_option("display.width", 200)
    print(T.round(3).to_string(index=False)); print(pd.DataFrame(vs).round(3).to_string(index=False)); print("zachowana część wkładu premii:", {k: round(v, 2) for k, v in share.items()})
    json.dump({"tests": T.to_dict("records"), "vs_pelny": vs, "zachowana_czesc": share, "korelacje_po_etf": P.loc["2024-01-11":].corr().round(3).to_dict()},
              open(os.path.join(OUT, "premium_parts.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
