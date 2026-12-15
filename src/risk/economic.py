"""Wartość ekonomiczna prognoz ryzyka (H8): czy lepsza prognoza przekłada się na pieniądze.

1. Strategia ze stałym poziomem ryzyka (volatility targeting; Fleming, Kirby i Ostdiek, 2001;
   Moreira i Muir, 2017): ekspozycja na BTC w_t = cel / prognoza zmienności, z limitem dźwigni i
   kosztem transakcyjnym od zmiany ekspozycji. Wersja tygodniowa (prognoza na 7 dni, zmiana pozycji
   raz w tygodniu) i dzienna (prognoza na 1 dzień, ze strefą bez transakcji). Dobra prognoza = strategia
   trafia w docelowe ryzyko, ma mniejsze obsunięcia i lepszy stosunek zysku do ryzyka.
   Opłata za wyniki (performance fee) Delta: roczna kwota (w punktach bazowych), którą inwestor o
   kwadratowej funkcji użyteczności z awersją do ryzyka gamma zapłaciłby za przejście z modelu A na B
   (Fleming i in., 2001): średnia U(R_B - Delta) = średnia U(R_A), U(R) = R - gamma / (2(1+gamma)) R^2.

2. Wymóg kapitałowy w stylu Bazylei (podejście modeli wewnętrznych): kapitał_t =
   max(VaR10_t, (3 + k) x średni VaR10 z 60 dni), VaR10 = VaR 1% x pierwiastek z 10, k z "sygnalizacji
   świetlnej" według liczby przekroczeń VaR 1% w ostatnich 250 dniach (0-4: 0, 5: 0,4, 6: 0,5,
   7: 0,65, 8: 0,75, 9: 0,85, 10+: 1). Lepszy model = niższy średni kapitał bez strefy czerwonej.

Wejście: data/processed/risk/var_es.parquet (src.risk.var_es).
"""
import numpy as np
import pandas as pd
from scipy.optimize import brentq

TARGET_VOL = 40.0          # % rocznie
MAX_LEVERAGE = 2.0
COST = 0.001               # 10 pb od zmiany ekspozycji
DAYS = 365
TRAFFIC = {5: 0.4, 6: 0.5, 7: 0.65, 8: 0.75, 9: 0.85}


def vol_target_returns(g: pd.DataFrame, band: float = 0.0) -> pd.DataFrame:
    """Strategia dzienna. g: jeden model, kolumny date, r (zwrot log %, dzień prognozowany), sigma (%).
    band > 0: strefa bez transakcji - pozycja zmienia się dopiero, gdy docelowa ekspozycja odbiega od
    bieżącej o więcej niż band (względnie); bez niej modele z danymi 5-minutowymi co tydzień skaczą
    ekspozycją w weekendy (niższa zmienność w soboty) i płacą duże koszty transakcyjne."""
    g = g.sort_values("date").set_index("date")
    target_d = TARGET_VOL / np.sqrt(DAYS)
    wt = np.minimum(target_d / g["sigma"], MAX_LEVERAGE).to_numpy()
    w = np.empty_like(wt)
    cur = wt[0]
    for i, x in enumerate(wt):
        if band == 0 or abs(x / cur - 1) > band:
            cur = x
        w[i] = cur
    w = pd.Series(w, index=g.index)
    simple = np.expm1(g["r"] / 100)
    turnover = w.diff().abs().fillna(w.iloc[0])
    return pd.DataFrame({"w": w, "ret": w * simple - COST * turnover, "bh": simple})


def weekly_target_returns(g7: pd.DataFrame, daily_simple: pd.Series) -> pd.DataFrame:
    """Strategia tygodniowa: w niedzielę prognoza zmienności na kolejne 7 dni (sigma z modeli h = 7),
    ekspozycja ustalana na cały następny tydzień (pon.-niedz.). daily_simple: dzienne zwroty proste."""
    g7 = g7.sort_values("date").set_index("date")
    sun = g7[g7.index.dayofweek == 6]
    target_w = TARGET_VOL * np.sqrt(7 / DAYS)
    w = np.minimum(target_w / sun["sigma"], MAX_LEVERAGE)
    wd = w.reindex(daily_simple.index, method="ffill").shift(1)
    turnover = wd.diff().abs().fillna(0)
    out = pd.DataFrame({"w": wd, "ret": wd * daily_simple - COST * turnover, "bh": daily_simple}).dropna()
    return out.loc[sun.index.min() + pd.Timedelta(days=1):]


def strategy_stats(R: pd.DataFrame) -> dict:
    ret = R["ret"]
    ann_mean = ret.mean() * DAYS
    ann_vol = ret.std() * np.sqrt(DAYS)
    wealth = (1 + ret).cumprod()
    mdd = (wealth / wealth.cummax() - 1).min()
    realized = ret.rolling(30).std() * np.sqrt(DAYS) * 100
    return {"zwrot roczny (%)": 100 * ann_mean, "zmienność roczna (%)": 100 * ann_vol,
            "Sharpe": ann_mean / ann_vol if ann_vol > 0 else np.nan,
            "maks. obsunięcie (%)": 100 * mdd,
            "odchylenie od celu ryzyka (pp)": float(np.sqrt(((realized - TARGET_VOL) ** 2).mean())),
            "średnia dźwignia": R["w"].mean()}


def performance_fee(ret_a: pd.Series, ret_b: pd.Series, gamma: float) -> float:
    """Roczna opłata w pb za przejście z A na B (dodatnia = B lepszy)."""
    d = pd.concat([ret_a, ret_b], axis=1).dropna()
    a, b = d.iloc[:, 0].to_numpy(), d.iloc[:, 1].to_numpy()
    k = gamma / (2 * (1 + gamma))
    U = lambda x: (x - k * x ** 2).mean()   # noqa: E731
    target = U(a)
    f = lambda delta: U(b - delta) - target   # noqa: E731
    try:
        delta = brentq(f, -0.05, 0.05)
    except ValueError:
        return np.nan
    return delta * DAYS * 1e4


def capital_charge(g: pd.DataFrame) -> pd.DataFrame:
    """Dzienny wymóg kapitałowy (% wartości pozycji) i liczba przekroczeń VaR 1% w ostatnich 250 dniach."""
    g = g.sort_values("date").set_index("date")
    var10 = -g["VaR0.01"] * np.sqrt(10)                    # strata dodatnia, %
    hits = (g["r"] < g["VaR0.01"]).astype(int)
    n250 = hits.rolling(250, min_periods=1).sum().shift(1).fillna(0)
    k = n250.map(lambda n: 1.0 if n >= 10 else TRAFFIC.get(int(n), 0.0))
    charge = np.maximum(var10, (3 + k) * var10.rolling(60, min_periods=1).mean())
    return pd.DataFrame({"charge": charge, "n250": n250, "red": n250 >= 10})


def capital_stats(C: pd.DataFrame) -> dict:
    return {"średni kapitał (% pozycji)": C["charge"].mean(), "maks. przekroczeń w 250 dniach": int(C["n250"].max()),
            "dni w strefie czerwonej": int(C["red"].sum())}


def sharpe_diff_ci(ret_a: pd.Series, ret_b: pd.Series, B: int = 2000, block: int = 20, seed: int = 0) -> tuple:
    """Różnica rocznego Sharpe'a (B - A) i 90% przedział z bootstrapu blokowego (kołowego) -
    pokazuje, ile w różnicy jest szumu wynikającego z trendu ceny."""
    d = pd.concat([ret_a, ret_b], axis=1).dropna().to_numpy()
    T = len(d)
    sr = lambda x: x.mean(axis=0) / x.std(axis=0) * np.sqrt(DAYS)   # noqa: E731
    base = sr(d)
    rng = np.random.default_rng(seed)
    n_blocks = int(np.ceil(T / block))
    diffs = np.empty(B)
    for i in range(B):
        idx = ((rng.integers(0, T, n_blocks)[:, None] + np.arange(block)[None, :]) % T).ravel()[:T]
        s = sr(d[idx])
        diffs[i] = s[1] - s[0]
    return base[1] - base[0], np.quantile(diffs, 0.05), np.quantile(diffs, 0.95)
