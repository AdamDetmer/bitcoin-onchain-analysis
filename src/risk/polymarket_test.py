"""Tłum, który ryzykuje własne pieniądze (Polymarket), kontra model ryzyka: kto lepiej ocenia, gdzie będzie cena BTC?

Kontrakty "Bitcoin above X on DATA" (ok. 11 progów dziennie od 09.2025) rozliczają się o 12:00 czasu nowojorskiego według ceny BTC/USDT
na Binance. Cena kontraktu "Yes" to prawdopodobieństwo według grających. Bierzemy ją z 00:00 UTC dnia rozliczenia (16-17 h wcześniej)
i porównujemy z prawdopodobieństwem z modelu, który zna dane tylko do tej samej chwili:
    P(cena > X) = udział dotychczasowych dni, w których standaryzowany zwrot od 00:00 UTC do południa w NY przekroczył ln(X / S0) / s,
    s = prognoza zmienności na dany dzień (var_es.parquet) * pierwiastek udziału wariancji przypadającej na te godziny (średnia z
    poprzednich 365 dni, osobno weekend i dzień roboczy).

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: Polymarket vs HAR + rynek, wynik Briera uśredniony po progach danego dnia, DM dwustronny na dniach, p < 0,05;
  - pomocniczo: mieszanka pół na pół vs każde źródło osobno (czy tłum wnosi coś ponad model); strata logarytmiczna (prawdopodobieństwa
    przycięte do 0,5-99,5%); model z nastrojami (HAR + rynek + warstwy) vs HAR + rynek; ogony: czy grający przepłacają za mało
    prawdopodobne spadki i wzrosty (progi z prawdopodobieństwem w modelu 0,5-10%, błędy grupowane po dniach);
    "optymizm" grających (średnio Polymarket minus model na progach 10-90%): związek z nastrojami trzech grup i ze zwrotem do rozliczenia;
  - bez filtra po obrocie (końcowy obrót nie jest znany z góry); wszystko raportowane.
Analiza eksploracyjna: jedna, krótka próba (09.2025-12.2026). Ceny nie uwzględniają spreadu, więc nie jest to test zysku.

Uruchomienie z katalogu głównego repo (CPU, kilkanaście sekund):
    python -m src.market.polymarket --events --prices
    python -m src.risk.polymarket_test
Wynik: data/processed/risk/polymarket.json, polymarket.parquet
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from scipy.stats import norm

from src.market.polymarket import DAILY_FROM, EVENTS, PRICES
from src.risk.long_eval import REF, VAR_ES
from src.risk.placebo import SCALE

OUT = os.path.join("data", "processed", "risk")
MODELS = {"model": REF, "model z nastrojami": SCALE}
CORE = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]


def noon_table() -> pd.DataFrame:
    """Dla każdego dnia UTC: cena o 00:00, zwrot (%) do południa w NY i udział wariancji dnia przypadający na te godziny."""
    k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "close"])
    c = k.assign(ts=pd.to_datetime(k["ts"], utc=True) + pd.Timedelta(minutes=5)).set_index("ts")["close"].loc["2020-01-01":]     # cena w chwili ts
    days = pd.date_range(c.index[0].ceil("D"), c.index[-1].floor("D") - pd.Timedelta(days=1), tz="UTC")
    noon = pd.DatetimeIndex([pd.Timestamp(f"{d:%Y-%m-%d} 12:00", tz="America/New_York") for d in days]).tz_convert("UTC")
    r2 = np.log(c).diff() ** 2
    cum = r2.cumsum()
    at = lambda t: cum.reindex(t).to_numpy()
    T = pd.DataFrame({"s0": c.reindex(days).to_numpy(), "s1": c.reindex(noon).to_numpy(), "udzial": (at(noon) - at(days)) / (at(days + pd.Timedelta(days=1)) - at(days))}, index=days.tz_localize(None))
    T["ret"] = 100 * np.log(T["s1"] / T["s0"])
    we = T.index.dayofweek >= 5
    f = pd.Series(np.nan, T.index)
    for w in (True, False):
        x = T.loc[we == w, "udzial"]
        f[we == w] = x.shift(1).rolling("365D", min_periods=50).mean()
    return T.assign(frac=f)


def contracts() -> pd.DataFrame:
    E, P = pd.read_parquet(EVENTS), pd.read_parquet(PRICES)
    E = E[(E["end"] >= DAILY_FROM) & E["wynik"].isin([0.0, 1.0])].copy()
    ny = E["end"].dt.tz_convert("America/New_York")
    E = E[(ny.dt.hour == 12) & (ny.dt.minute == 0)]
    E["date"] = E["end"].dt.floor("D").dt.tz_localize(None)
    E["t"] = (E["date"] - pd.Timestamp(0)) // pd.Timedelta(seconds=1)
    return E.merge(P.astype({"t": "int64"}), on=["token_yes", "t"]).rename(columns={"p": "polymarket"}).drop_duplicates(["date", "strike"])


def model_prob(K: pd.DataFrame, T: pd.DataFrame, name: str) -> np.ndarray:
    D = pd.read_parquet(VAR_ES)
    s = D[D["model"] == name].set_index("date")["sigma"]
    s = s * np.sqrt(T["frac"].reindex(s.index))
    z = (T["ret"].reindex(s.index) / s).dropna()
    out = np.full(len(K), np.nan)
    for d, g in K.groupby("date").groups.items():
        if d in s.index and np.isfinite(s[d]):
            past = z[z.index < d].to_numpy()
            x = 100 * np.log(K.loc[g, "strike"].to_numpy() / T.at[d, "s0"]) / s[d]
            out[K.index.get_indexer(g)] = (past[None, :] > x[:, None]).mean(1)
    return out


def clustered(d: pd.Series, day: pd.Series) -> tuple[float, float]:
    """Średnia po dniach i p dwustronne."""
    m = d.groupby(day).mean()
    return float(m.mean()), float(2 * norm.sf(abs(m.mean() / (m.std() / np.sqrt(len(m))))))


def main() -> None:
    from statsmodels.regression.linear_model import OLS
    from src.divergence.index import build_index
    from src.regimes.evaluation import diebold_mariano
    T, K = noon_table(), contracts().reset_index(drop=True)
    for c, m in MODELS.items():
        K[c] = model_prob(K, T, m)
    K = K.dropna(subset=list(MODELS)).reset_index(drop=True)
    K["mieszanka"] = (K["polymarket"] + K["model"]) / 2
    real = (T["s1"].reindex(K["date"]).to_numpy() > K["strike"]).astype(float)
    zgodne = float(np.nanmean(real == K["wynik"]))
    src = ["polymarket", "model", "model z nastrojami", "mieszanka"]
    clip = lambda p: p.clip(0.005, 0.995)
    B = pd.DataFrame({c: ((K[c] - K["wynik"]) ** 2).groupby(K["date"]).mean() for c in src})
    G = pd.DataFrame({c: -(K["wynik"] * np.log(clip(K[c])) + (1 - K["wynik"]) * np.log(1 - clip(K[c]))).groupby(K["date"]).mean() for c in src})
    rows = []
    for miara, L in (("Brier", B), ("logarytmiczna", G)):
        for a, b in [("polymarket", "model"), ("mieszanka", "model"), ("mieszanka", "polymarket"), ("model z nastrojami", "model")]:
            t = diebold_mariano(L[a], L[b])
            rows.append({"miara": miara, "test": "główny" if (miara, a) == ("Brier", "polymarket") else "", "a": a, "b": b, "dni": len(L), "strata_a": float(L[a].mean()), "strata_b": float(L[b].mean()),
                         "zmiana_pct": 100 * float(L[a].mean() / L[b].mean() - 1), "t": t["DM"], "p": t["p"]})
    tails = []
    for name, p_event, sign in [("duży spadek", 1 - K["model"], -1), ("duży wzrost", K["model"], 1)]:
        s = p_event.between(0.005, 0.10)
        ev = lambda c: (K[c] if sign > 0 else 1 - K[c])[s]
        d1, d2 = clustered(ev("polymarket") - ev("wynik"), K["date"][s]), clustered(ev("model") - ev("wynik"), K["date"][s])
        tails.append({"ogon": name, "kontrakty": int(s.sum()), "dni": int(K["date"][s].nunique()), "polymarket_pct": 100 * float(ev("polymarket").mean()), "model_pct": 100 * float(ev("model").mean()),
                      "zdarzylo_sie_pct": 100 * float(ev("wynik").mean()), "p_polymarket": d1[1], "p_model": d2[1]})
    mid = K["model"].between(0.10, 0.90)
    opt = 100 * (K["polymarket"] - K["model"])[mid].groupby(K["date"][mid]).mean()
    core = build_index(pd.read_parquet("data/processed/sentiment_panel.parquet")).set_index("date")[CORE]
    core.index = core.index + pd.Timedelta(days=1)                       # nastroje znane przed 00:00 dnia rozliczenia
    X = pd.concat([opt.rename("optymizm"), core, T["ret"]], axis=1).dropna()
    lag = int(np.floor(4 * (len(X) / 100) ** (2 / 9)))
    assoc = []
    z = lambda s: (s - s.mean()) / s.std()
    for c in CORE + ["ret"]:
        y, x = (X["ret"], X["optymizm"]) if c == "ret" else (z(X["optymizm"]), z(X[c]))
        m = OLS(y.to_numpy(), np.column_stack([np.ones(len(X)), z(x)])).fit(cov_type="HAC", cov_kwds={"maxlags": max(lag, 7)})
        assoc.append({"zmienna": "zwrot do rozliczenia (na 1 odch. optymizmu, pkt %)" if c == "ret" else c, "wsp": float(m.params[1]), "t": float(m.tvalues[1]), "p": float(m.pvalues[1])})
    bins = pd.cut(K["polymarket"], [-0.001, 0.05, 0.15, 0.3, 0.5, 0.7, 0.85, 0.95, 1.001])
    cal = K.groupby(bins, observed=True).agg(n=("wynik", "size"), polymarket=("polymarket", "mean"), model=("model", "mean"), wynik=("wynik", "mean")).reset_index(drop=True)
    out = {"dni": len(B), "kontrakty": len(K), "od": f"{B.index.min():%Y-%m-%d}", "do": f"{B.index.max():%Y-%m-%d}", "zgodnosc_rozliczen": zgodne, "optymizm_srednio_pkt": float(opt.mean()),
           "tests": rows, "ogony": tails, "zwiazki": assoc, "kalibracja": cal.to_dict("records")}
    json.dump(out, open(os.path.join(OUT, "polymarket.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    K[["date", "strike", "volume", "wynik", *src]].to_parquet(os.path.join(OUT, "polymarket.parquet"), index=False)
    pd.set_option("display.width", 200)
    print({k: v for k, v in out.items() if not isinstance(v, list)})
    for t in (rows, tails, assoc, cal):
        print(pd.DataFrame(t).round(4).to_string(index=False), "\n")


if __name__ == "__main__":
    main()
