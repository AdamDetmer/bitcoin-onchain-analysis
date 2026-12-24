"""Drugi model ocenia sygnał pierwszego (meta-labeling; López de Prado, 2018) - pomysł 1 z pomysly_i_notatki.md, wersja dzienna.

Sygnał bazowy to prosty trend: "BTC wzrósł przez ostatnie 30 dni" -> kupuj na jutro. Nie jest strojony. Drugi model nie zgaduje kierunku,
tylko odpowiada, czy sygnałowi warto dziś zaufać: P(cena dotknie +1 odchylenia przed -1 odchyleniem w ciągu 7 dni), gdzie odchylenie =
prognoza dziennej zmienności HAR + rynek * pierwiastek z 7, a dotknięcia liczymy na świecach 5-minutowych; gdy nic nie zostało dotknięte,
liczy się znak zwrotu po 7 dniach. Logit z karą L2 (C = 0,1), uczony co miesiąc tylko na dniach z sygnałem, których 7-dniowe okno
już się skończyło.
  Kontekst "rynek": zmienność (HAR, DVOL), VIX, zwroty 1/7/30 dni, skok; "nastroje": rynek + tłum, wieloryby, instytucje, rozrzut.
Pozycja: 0%, 25%, 50% lub 100% według ćwiartki, w której dzisiejsze P mieści się na tle P z próby uczącej. Koszt 10 pb od zmiany pozycji.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - test główny: strategia z pozycją od modelu "nastroje" vs ten sam sygnał ze stałą pozycją o takiej samej średniej wielkości; średnia
    różnica dziennych zwrotów netto, HAC, jednostronnie, 2021-2026, p < 0,05;
  - pomocniczo: "nastroje" vs "rynek" (co dają nastroje); AUC obu modeli z przedziałem z bootstrapu blokowego (30 dni); po ETF-ach;
    kup i trzymaj oraz pełny sygnał jako tło; Sharpe i maksymalne obsunięcie;
  - bez zmian progów, okien i zmiennych po wyniku.
Oczekiwanie: raczej brak efektu, bo badane zmienne nie przewidywały kierunku (H4, H5, turniej modeli).

Uruchomienie z katalogu głównego repo (CPU, poniżej minuty):
    python -m src.risk.meta_label
Wynik: data/processed/risk/meta_label.json, meta_label.parquet
"""
from __future__ import annotations

import json
import os
import warnings

import numpy as np
import pandas as pd
from scipy.stats import norm

from src.risk.long_eval import ETF, REF, VAR_ES

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
MARKET = ["har_d", "har_w", "har_m", "iv_dvol", "vix", "ret_d", "ret_w", "ret_m", "jump"]
CORE = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]
H, COST, START, SIZES = 7, 0.001, pd.Timestamp("2021-01-01"), np.array([0.0, 0.25, 0.5, 1.0])


def sigma_all(X: pd.DataFrame, groups: dict, y1: pd.Series) -> pd.Series:
    """Prognoza dziennej zmienności (%) na dzień po dacie X; przed 2021 z modelu uczonego kwartalnie na wcześniejszych dniach."""
    from src.forecast.models import OLS
    s = pd.Series(np.nan, X.index)
    qs = list(pd.date_range("2018-10-01", START, freq="QS"))
    for a, b in zip(qs[:-1], qs[1:]):
        tr = (X.index <= a - pd.Timedelta(days=2)) & y1.notna()
        seg = (X.index >= a) & (X.index < b)
        s[seg] = np.sqrt(OLS(groups["har"] + groups["rynek"]).fit(X[tr], y1[tr].to_numpy()).predict_var(X[seg]))
    D = pd.read_parquet(VAR_ES)
    v = D[D["model"] == REF].set_index("date")["sigma"]
    v.index = v.index - pd.Timedelta(days=1)                       # var_es: data = dzień prognozowany
    return v.reindex(s.index).combine_first(s)


def labels(days: pd.DatetimeIndex, sig: pd.Series) -> pd.Series:
    k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "high", "low", "close"])
    t = pd.to_datetime(k["ts"]).dt.tz_localize(None).to_numpy("datetime64[ns]")
    hi, lo, c = (k[x].to_numpy() for x in ("high", "low", "close"))
    out = pd.Series(np.nan, days)
    for d in days:
        i = np.searchsorted(t, np.datetime64(d + pd.Timedelta(days=1)))
        j = np.searchsorted(t, np.datetime64(d + pd.Timedelta(days=1 + H)))
        if not np.isfinite(sig[d]) or i == 0 or j >= len(t):
            continue
        p0, w = c[i - 1], sig[d] / 100 * np.sqrt(H)
        up, dn = hi[i:j] >= p0 * np.exp(w), lo[i:j] <= p0 * np.exp(-w)
        u, n = (np.argmax(x) if x.any() else np.inf for x in (up, dn))
        out[d] = float(c[j - 1] > p0) if u == n else float(u < n)
    return out


def walk(X: pd.DataFrame, cols: list[str], y: pd.Series, sig: pd.Series) -> pd.DataFrame:
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    out = []
    refits = list(pd.date_range(START, X.index.max(), freq="MS"))
    for R, Rn in zip(refits, refits[1:] + [X.index.max() + pd.Timedelta(days=1)]):
        tr = (X.index < R - pd.Timedelta(days=H + 1)) & (sig == 1) & y.notna()
        seg = (X.index >= R - pd.Timedelta(days=1)) & (X.index < Rn - pd.Timedelta(days=1))
        m = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression(C=0.1, max_iter=1000)).fit(X.loc[tr, cols], y[tr])
        ptr, p = m.predict_proba(X.loc[tr, cols])[:, 1], m.predict_proba(X.loc[seg, cols])[:, 1]
        out.append(pd.DataFrame({"p": p, "w": SIZES[np.searchsorted(np.quantile(ptr, [0.25, 0.5, 0.75]), p)]}, index=X.index[seg]))
    return pd.concat(out)


def auc_ci(y: np.ndarray, P: dict, block: int = 30, reps: int = 1000) -> dict:
    from sklearn.metrics import roc_auc_score
    rng, n = np.random.default_rng(0), len(y)
    B = {k: [] for k in P}
    for _ in range(reps):
        ix = (rng.integers(0, n, int(np.ceil(n / block)))[:, None] + np.arange(block)).ravel()[:n] % n
        if 0 < y[ix].mean() < 1:
            for k, p in P.items():
                B[k].append(roc_auc_score(y[ix], p[ix]))
    names = list(P)
    out = {k: {"AUC": float(roc_auc_score(y, P[k])), "przedzial": np.quantile(B[k], [0.025, 0.975]).tolist()} for k in names}
    out["roznica"] = {"AUC": out[names[1]]["AUC"] - out[names[0]]["AUC"], "przedzial": np.quantile(np.subtract(B[names[1]], B[names[0]]), [0.025, 0.975]).tolist()}
    return out


def stats(r: pd.Series) -> dict:
    eq = (1 + r).cumprod()
    return {"zwrot_roczny_pct": 100 * float(eq.iloc[-1] ** (365 / len(r)) - 1), "sharpe": float(r.mean() / r.std() * np.sqrt(365)), "max_obsuniecie_pct": 100 * float((eq / eq.cummax() - 1).min())}


def main() -> None:
    from src.forecast.features import build
    from src.regimes.evaluation import diebold_mariano
    X, groups, T = build()
    r = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()["log_return"]
    nxt = np.expm1(r.shift(-1).reindex(X.index))
    sigma = sigma_all(X, groups, T["y1"])
    sig = (r.rolling(30).sum().reindex(X.index) > 0).astype(int)
    y = labels(X.index, sigma)
    W = {"rynek": walk(X, MARKET, y, sig), "nastroje": walk(X, MARKET + CORE, y, sig)}
    idx = W["rynek"].index[nxt.reindex(W["rynek"].index).notna()]
    pos = {"kup i trzymaj": pd.Series(1.0, idx), "sygnał, pełna pozycja": sig[idx].astype(float), **{f"sygnał + {k}": sig[idx] * w["w"].reindex(idx) for k, w in W.items()}}
    for k in ("rynek", "nastroje"):
        avg = pos[f"sygnał + {k}"].sum() / sig[idx].sum()
        pos[f"sygnał, stałe {k}"] = sig[idx] * avg
    ret = {k: p * nxt[idx] - COST * p.diff().abs().fillna(p.iloc[0]) for k, p in pos.items()}
    rows, tab = [], []
    for per, s in {"2021–2026": idx >= START - pd.Timedelta(days=1), "po ETF": idx >= ETF}.items():
        for kind, a, b in [("główny", "sygnał + nastroje", "sygnał, stałe nastroje"), ("", "sygnał + rynek", "sygnał, stałe rynek"), ("", "sygnał + nastroje", "sygnał + rynek")]:
            t = diebold_mariano(ret[a][s], ret[b][s])
            rows.append({"okres": per, "test": kind if per == "2021–2026" else "", "a": a, "b": b, "dni": int(s.sum()), "roznica_pct_rocznie": 100 * 365 * t["mean_diff"], "t": t["DM"], "p_jednostronne": float(norm.sf(t["DM"]))})
        tab += [{"okres": per, "strategia": k, "srednia_pozycja": float(pos[k][s].mean()), **stats(ret[k][s])} for k in pos]
    ok = (sig[idx] == 1) & y[idx].notna()
    auc = {per: auc_ci(y[idx][ok & s].to_numpy(), {k: w["p"].reindex(idx)[ok & s].to_numpy() for k, w in W.items()}) for per, s in {"2021–2026": idx >= START - pd.Timedelta(days=1), "po ETF": idx >= ETF}.items()}
    json.dump({"tests": rows, "strategie": tab, "auc": auc, "udzial_trafien": float(y[idx][ok].mean()), "dni_z_sygnalem": int(ok.sum())}, open(os.path.join(OUT, "meta_label.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)
    pd.DataFrame({**{f"poz: {k}": v for k, v in pos.items()}, **{f"zwrot: {k}": v for k, v in ret.items()}, "etykieta": y[idx]}).reset_index(names="date").to_parquet(os.path.join(OUT, "meta_label.parquet"), index=False)
    pd.set_option("display.width", 200)
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print(pd.DataFrame(tab).round(2).to_string(index=False)); print(json.dumps(auc, ensure_ascii=False)); print("trafień", round(y[idx][ok].mean(), 3), "dni", int(ok.sum()))


if __name__ == "__main__":
    main()
