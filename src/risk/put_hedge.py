"""Czy H8 pomaga zdecydować, kiedy kupić ubezpieczenie? Opcje put 5% poniżej ceny (pomysł 7 z drugiej listy).

Portfel: 1 BTC. W dni alarmu, na koniec dnia t, kupujemy put z ceną wykonania 95% kursu i 3 dniami do wygaśnięcia, a dzień później sprzedajemy go
(2 dni do wygaśnięcia). Ceny z wzoru Blacka-Scholesa na uśmiechu zmienności z transakcji Deribit z tego samego dnia (src.risk.option_tail).
Koszty: 5% ceny opcji przy kupnie i przy sprzedaży (połowa rozpiętości) oraz opłata Deribit 0,03% kursu, najwyżej 12,5% ceny opcji, za każdą stronę.
Alarm: prognoza VaR 2,5% na jutro gorsza niż 80% prognoz tego samego modelu z ostatnich 365 dni; reguła jest ta sama dla każdego modelu.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: alarm z H8 vs alarm z HAR + rynek, po 11.01.2024: różnica rocznego równoważnika pewności (CRRA, awersja 5) > 0,
    jednostronnie, bootstrap bloków 20 dni, 5000 losowań, p < 0,05;
  - pomocniczo: bez ochrony, ochrona stała, alarm GARCH-t, okres 2021-2026, koszty 0 i dwukrotne, ES 5% i największe obsunięcie portfela.

    python -m src.risk.put_hedge      (CPU, ok. 20 s)
Wynik: data/processed/risk/put_hedge.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from scipy.stats import norm

from src.risk.long_eval import REF, VAR_ES
from src.risk.option_tail import DENS, K_MAX
from src.risk.placebo import TAIL

STRIKE, BUY_D, SELL_D, HALF, FEE, FEE_CAP, Q, WIN, GAMMA = 0.95, 3, 2, 0.05, 0.0003, 0.125, 0.80, 365, 5
OUT = os.path.join("data", "processed", "risk", "put_hedge.json")


def put(log_m: pd.Series, days: float, O: pd.DataFrame) -> pd.Series:
    """Cena opcji put jako część kursu; log_m = log(cena wykonania / kurs)."""
    T, a = days / 365, O["sm_level"]
    k = (log_m / (np.exp(a) * np.sqrt(T))).clip(-K_MAX, K_MAX)
    v = np.exp((a + O["sm_slope"] * k + O["sm_curv"] * k ** 2).clip(a - 0.7, a + 1.2)) * np.sqrt(T)
    d2 = (-log_m - v ** 2 / 2) / v
    return np.exp(log_m) * norm.cdf(-d2) - norm.cdf(-d2 - v)


def hedge_pnl(S: pd.Series, O: pd.DataFrame, mult: float = 1.0) -> pd.DataFrame:
    """Zysk z kupna na koniec t i sprzedaży na koniec t+1, jako część kursu z dnia t; indeks = t+1."""
    cost = lambda px, spot: mult * (HALF * px + np.minimum(FEE * spot, FEE_CAP * px))
    r = np.log(S.shift(-1) / S)
    buy = put(pd.Series(np.log(STRIKE), index=S.index), BUY_D, O)
    sell = put(np.log(STRIKE) - r, SELL_D, O.shift(-1)) * np.exp(r)               # w jednostkach kursu z dnia t
    out = pd.DataFrame({"premia": buy, "wynik": sell - cost(sell, np.exp(r)) - buy - cost(buy, 1.0), "spot": np.expm1(r)})
    out.index = out.index + pd.Timedelta(days=1)
    return out


def ce(x: np.ndarray, axis: int = -1) -> np.ndarray:
    """Roczny równoważnik pewności (%), CRRA; portfel codziennie wraca do 1 BTC wartości kapitału."""
    return 100 * 365 * np.log(((1 + x) ** (1 - GAMMA)).mean(axis)) / (1 - GAMMA)


def boot(a: np.ndarray, b: np.ndarray, block: int = 20, B: int = 5000) -> tuple[float, list, float]:
    n, rng = len(a), np.random.default_rng(0)
    i = ((rng.integers(0, n, (B, n // block + 1))[:, :, None] + np.arange(block)) % n).reshape(B, -1)[:, :n]
    d = ce(a[i]) - ce(b[i])
    return float(ce(a) - ce(b)), [float(q) for q in np.quantile(d, [.025, .975])], float((d <= 0).mean())


def main() -> None:
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index().asfreq("D")
    O = pd.read_parquet(DENS).set_index("date").sort_index().reindex(p.index).ffill(limit=3)
    D = pd.read_parquet(VAR_ES)
    q = D.pivot(index="date", columns="model", values="VaR0.025")[[REF, TAIL, "GARCH-t"]]
    A = pd.DataFrame({m: q[m] < q[m].shift(1).rolling(WIN, min_periods=180).quantile(1 - Q) for m in q}).loc["2021-07-01":]  # pierwsze pół roku: próg się dopiero ustala
    A["zawsze"], A["nigdy"] = True, False
    H = {k: hedge_pnl(p["price"], O, k).reindex(A.index) for k in (0.0, 1.0, 2.0)}
    print("premia put w % kursu, mediana:", round(100 * H[1.0]["premia"].median(), 3), "; braki cen:", int(H[1.0]["wynik"].isna().sum()))
    chk = 100 * H[0.0].loc["2024-01-11":, "wynik"].mean()
    print(f"średni dzienny wynik samej opcji bez kosztów po ETF: {chk:.3f}% kursu")
    rows, tests = [], []
    for per, start in (("po ETF", "2024-01-11"), ("07.2021–2026", "2021-07-01")):
        for k, h in H.items():
            h = h.loc[start:].dropna()
            R = {m: (h["spot"] + h["wynik"].where(A.loc[h.index, m], 0.0)).to_numpy() for m in A}
            for m, x in R.items():
                w = np.cumprod(1 + x)
                rows.append({"okres": per, "koszty_x": k, "alarm": m, "dni_ochrony_pct": 100 * float(A.loc[h.index, m].mean()), "rownowaznik_pct": float(ce(x)), "zwrot_roczny_pct": 100 * (w[-1] ** (365 / len(x)) - 1),
                             "ES5_pct": 100 * float(np.sort(x)[:int(.05 * len(x))].mean()), "obsuniecie_pct": 100 * float((w / np.maximum.accumulate(w) - 1).min()), "n": len(x)})
            for m, b in ((TAIL, REF), (TAIL, "nigdy"), (REF, "nigdy"), ("zawsze", "nigdy")):
                d, ci, pv = boot(R[m], R[b])
                tests.append({"okres": per, "koszty_x": k, "test": "główny" if (per, k, m, b) == ("po ETF", 1.0, TAIL, REF) else "", "model": m, "odniesienie": b, "roznica": d, "ci95": ci, "p_jednostronne": pv, "n": len(h)})
    pd.set_option("display.width", 230)
    print(pd.DataFrame(rows).query("koszty_x == 1").round(2).to_string(index=False)); print(pd.DataFrame(tests).round(3).to_string(index=False))
    both = A.loc["2024-01-11":, [TAIL, REF]]
    print("alarmy po ETF: oba", int(both.all(axis=1).sum()), "tylko H8", int((both[TAIL] & ~both[REF]).sum()), "tylko HAR", int((both[REF] & ~both[TAIL]).sum()))
    json.dump({"tests": tests, "portfele": rows}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
