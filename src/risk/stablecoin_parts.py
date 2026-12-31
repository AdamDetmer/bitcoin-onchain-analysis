"""H8 - czy za premią Coinbase stoi sam USDT, czy ogólny brak dolarów na rynku krypto (trzecia lista pomysłów, pkt 4). Opis mechanizmu, nie test hipotezy.

src.risk.premium_parts pokazało, że sam kurs USDT/USD w miejscu premii daje H8 prawie tyle co pełny model. Są dwa wyjaśnienia:
  A. chodzi o USDT: obawy o Tethera albo popyt i podaż tej jednej monety,
  B. chodzi o dolara w krypto: gdy brakuje gotówki, wszystkie stablecoiny odchylają się razem.
Podmieniamy premię na inne kursy i powtarzamy całą procedurę H8 (uczenie co miesiąc od 01.2021), jak w premium_parts.

Warianty (odchylenie od parytetu w %, znak jak w premii surowej: dodatnie, gdy stablecoin jest drogi):
  sam USDT        - USDT/USD (powtórzenie z premium_parts),
  sam USDC        - USDC/USD (USDC/USDT z Binance razy USDT/USD),
  sam DAI         - DAI/USD z Coinbase (od 05.2020; notowania kończą się w 2026 r.),
  USDT wobec USDC - 1 / (USDC/USDT) - 1: siła USDT względem drugiego stablecoina, bez udziału dolara.

USTALONE PRZED URUCHOMIENIEM (31.12.2026):
  - wariant "niesie sygnał", gdy zachowuje co najmniej połowę wkładu premii po 11.01.2024 (wkład = wynik bez premii minus wynik pełnego modelu);
  - A, gdy sygnał niosą "sam USDT" i "USDT wobec USDC", a "sam USDC" i "sam DAI" nie; B, gdy niosą go też USDC i DAI, a "USDT wobec USDC" nie;
    w każdym innym razie: nierozstrzygnięte;
  - bez wartości p i bez wpisu do rejestru testów. Model z prerejestracji się nie zmienia, nawet gdyby któryś wariant wypadł lepiej.

    python -m src.risk.stablecoin_parts [--jobs 6]      (CPU, ok. 6 min; dane: python -m src.market.stablecoin_rates)
Wynik: data/processed/risk/stablecoin_parts.json
"""
from __future__ import annotations

import argparse
import json
import os

import pandas as pd

import src.risk.var_es as V
from src.divergence.index import build_index
from src.risk.premium_parts import COL, OUT, RAW, compare, swap
from src.risk.robust_layers import core_without

ETF = "2024-01-11"


def deviations() -> pd.DataFrame:
    """Dzienne odchylenia stablecoinów od parytetu w %, dzień ważny przy co najmniej 20 godzinach."""
    s = pd.read_parquet(os.path.join(RAW, "stablecoin_rates_hourly.parquet")).set_index("ts")
    u = pd.read_parquet(os.path.join(RAW, "usdt_usd_hourly.parquet")).set_index("ts")["usdt_usd"]
    h = 100 * (pd.concat({"sam USDT": u, "sam USDC": s["usdc_usd"], "sam DAI": s["dai_usd"], "USDT wobec USDC": 1 / s["usdc_usdt"]}, axis=1, sort=True) - 1)
    g = h.groupby(h.index.normalize())
    return g.mean().where(g.count() >= 20)


def verdict(share: dict[str, float]) -> str:
    c = {k: v >= 0.5 for k, v in share.items()}
    if c["sam USDT"] and c["USDT wobec USDC"] and not c["sam USDC"] and not c["sam DAI"]:
        return "A: chodzi o sam USDT"
    if c["sam USDT"] and c["sam USDC"] and c["sam DAI"] and not c["USDT wobec USDC"]:
        return "B: ogólny brak dolarów w krypto"
    return "nierozstrzygnięte"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date").reset_index(drop=True)
    D, CORE = deviations(), list(V.CORE)
    variants = {"pełny model": (build_index(panel).set_index("date")[CORE], CORE), "bez premii": (core_without(panel, "instytucje", COL)[CORE], CORE)}
    variants |= {c: (swap(panel, COL, D[c]), CORE) for c in D}
    T, _, _, _ = compare(variants, a.jobs)
    e = T[T["okres"] == "po ETF"].set_index("wariant")["zmiana_pct"]
    share = {v: float((e["bez premii"] - e[v]) / (e["bez premii"] - e["pełny model"])) for v in D}
    after = D.loc[ETF:panel["date"].max()].assign(premia=panel.set_index("date")[COL])
    res = {"wynik": verdict(share), "zachowana_czesc": share, "zmiana_pct": {per: g.set_index("wariant")["zmiana_pct"].to_dict() for per, g in T.groupby("okres", sort=False)},
           "korelacje_po_etf": after.corr().round(3).to_dict(), "odch_std_po_etf": after.std().round(4).to_dict(), "pokrycie_po_etf": after.notna().mean().round(3).to_dict()}
    with open(os.path.join(OUT, "stablecoin_parts.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1, default=float)
    print(json.dumps(res, ensure_ascii=False, indent=1, default=float))


if __name__ == "__main__":
    main()
