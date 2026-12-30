"""Ulepszenie prognoz zmienności i ryzyka ogonowego (VaR/ES) cechami mikrostruktury 5-minutowej Binance
oraz regularyzacją regresji kwantylowej w ogonie H8 (plus diagnostyka zagadki północy UTC).

Wszystkie cechy pochodzą z istniejącego pliku data/raw/market/btc_5m.parquet (981 193 świec,
0 pobierania, 100% przyczynowe: wyłącznie dane do końca dnia t UTC). Żadne istniejące pipeline'y
ani model z prerejestracji nie są modyfikowane.

Składowe eksperymentu (ustalone przed uruchomieniem):
  A. Cechy mikrostruktury i wielkości zlecenia (pomysł #21 i #6 z pomysly_i_notatki_3.md):
     - avg_sz_z      : 365-dniowy z-score log(volume_usdt / trades) (średni rozmiar zlecenia; uwaga na
                       promocję zero-fee Binance 07.2022–03.2023, stąd też miary bezskalowe poniżej)
     - trades_z      : 365-dniowy z-score log(trades) (intensywność napływu zleceń)
     - sz_asym_d/w   : log(avg_sz_down / avg_sz_up) dla świec 5-min r<0 vs r>0 (dzień i średnia 7 dni;
                       bezskalowa miara wewnątrz dnia, odporna na promocję zero-fee)
     - down_vol_w    : 7-dniowa średnia udziału wolumenu USDT na świecach spadkowych (r<0)
     - rv_conc_d     : koncentracja Herfindahla wariancji sum(r^4) / (sum(r^2))^2 (krach vs płynny ruch)
     - us_rv_share   : udział sesji USA (14:00–21:00 UTC) w dziennej wariancji RV
     Porównanie QLIKE i FZ0 (1%, 2,5%, 5%) poza próbą (miesięczne refit 2021-01..2026-12) względem:
     HAR + rynek (REF) oraz HAR+ (stronger_base.py: q_d, q_x_har, rsneg_d, rsneg_w, jump_d).
     Dodatkowo wersja z regularyzacją Ridge (dobór alfa przez TimeSeriesSplit wewnątrz próby uczącej).

  B. Regularyzacja L1 w ogonie H8 i cechy mikrostruktury w ogonie:
     W src/risk/var_es.py regresja kwantylowa H8 działa bez kary (alpha=0.0), mimo że na poziomie 1%
     w próbie uczącej jest tylko kilkanaście przekroczeń. Testujemy ściśle wewnątrz próby uczącej:
     - H8 z regularyzacją L1 (dobór alpha na chronologicznym walidacyjnym ogonie próby uczącej)
     - HAR + rynek + mikro (skala) oraz warianty z ogonem mikro (sz_asym_w, down_vol_w, avg_sz_z)
     - H8 z ulepszoną skalą (HAR + rynek + mikro + warstwy)

  C. Diagnostyka zagadki północy UTC (pomysł #2 z pomysly_i_notatki_3.md):
     Wykluczenie pierwszych 15 min (00:00–00:15 UTC) albo 1 h (00:00–01:00 UTC) po północy z celu
     zwrotu i zmienności przy niezmienionych wejściach na 00:00 UTC.

Uruchomienie z katalogu głównego repo (CPU, ok. 1-2 min):
    python -m src.risk.orderflow_risk [--jobs 6]
Wynik: data/processed/risk/orderflow_risk.json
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
from scipy.stats import norm
from sklearn.linear_model import QuantileRegressor, RidgeCV
from sklearn.model_selection import TimeSeriesSplit

import src.risk.var_es as V
from src.divergence.index import rolling_z
from src.forecast.models import OLS, _Scaled
from src.risk.anatomy import PERIODS
from src.risk.long_eval import ETF, LEVELS, REF, VAR_ES, stress_flags
from src.risk.placebo import SCALE, TAIL, _data, _losses
from src.risk.stronger_base import STRONG, intraday_features

warnings.filterwarnings("ignore")

OUT = os.path.join("data", "processed", "risk", "orderflow_risk.json")
BTC_5M = os.path.join("data", "raw", "market", "btc_5m.parquet")

MICRO_COLS = ["avg_sz_z", "trades_z", "sz_asym_d", "sz_asym_w", "down_vol_w", "rv_conc_d", "us_rv_share"]
MICRO_TAIL = ["avg_sz_z", "sz_asym_w", "down_vol_w"]
ALPHA_GRID = (0.0, 0.003, 0.01, 0.03)


class RidgeScaled(_Scaled):
    """Regresja Ridge ze standaryzacją i doborem kary przez TimeSeriesSplit wewnątrz próby uczącej."""

    def __init__(self, cols: list[str], alphas: tuple[float, ...] | None = None):
        self.cols = list(cols)
        self.alphas = np.logspace(-2, 4, 25) if alphas is None else np.asarray(alphas, float)

    def fit(self, X, y, *_):
        Z = self._prep(X, fit=True)
        self.m = RidgeCV(alphas=self.alphas, cv=TimeSeriesSplit(5), scoring="neg_mean_squared_error").fit(Z, y)
        self._set_smear(X, y)
        return self

    def predict(self, X):
        return self.m.predict(self._prep(X))


def orderflow_features(k: pd.DataFrame | None = None, min_bars: int = 200) -> pd.DataFrame:
    """Dzienne przyczynowe cechy mikrostruktury i wielkości zlecenia ze świec 5-minutowych BTC."""
    cols = ["ts", "close", "volume_usdt", "trades"]
    if k is None:
        k = pd.read_parquet(BTC_5M, columns=cols)
    df = k.sort_values("ts").drop_duplicates("ts").copy()
    ts = pd.to_datetime(df["ts"])
    if ts.dt.tz is not None:
        ts = ts.dt.tz_convert("UTC").dt.tz_localize(None)
    df["ts"] = ts
    df = df.set_index("ts")

    r = np.log(df["close"]).diff()
    gap = df.index.to_series().diff()
    r = r.where(gap == pd.Timedelta(minutes=5))
    r2 = r ** 2
    r4 = r ** 4

    qvol = df["volume_usdt"].where((df["trades"] > 0) & (df["volume_usdt"] > 0))
    trd = df["trades"].where((df["trades"] > 0) & (df["volume_usdt"] > 0))
    is_dn = r < 0
    is_up = r > 0
    hour = df.index.hour
    is_us = (hour >= 14) & (hour < 21)

    tmp = pd.DataFrame({
        "r2": r2,
        "r4": r4,
        "ok": r.notna().astype(float),
        "qvol": qvol,
        "trd": trd,
        "qvol_dn": qvol.where(is_dn, 0.0),
        "trd_dn": trd.where(is_dn, 0.0),
        "qvol_up": qvol.where(is_up, 0.0),
        "trd_up": trd.where(is_up, 0.0),
        "r2_us": r2.where(is_us, 0.0),
    }, index=df.index)

    day = df.index.normalize()
    g = tmp.groupby(day).sum(min_count=1)
    valid = g["ok"] >= min_bars
    g = g.where(valid)

    avg_sz = (g["qvol"] / g["trd"]).where(g["trd"] > 0)
    avg_sz_dn = (g["qvol_dn"] / g["trd_dn"]).where(g["trd_dn"] > 0)
    avg_sz_up = (g["qvol_up"] / g["trd_up"]).where(g["trd_up"] > 0)

    F = pd.DataFrame(index=g.index)
    F["avg_sz_log"] = np.log(avg_sz)
    F["trades_log"] = np.log(g["trd"].where(g["trd"] > 0))
    F["sz_asym_d"] = np.log(avg_sz_dn / avg_sz_up)
    F["down_vol_d"] = (g["qvol_dn"] / (g["qvol_dn"] + g["qvol_up"])).where((g["qvol_dn"] + g["qvol_up"]) > 0)
    F["rv_conc_d"] = (g["r4"] / (g["r2"] ** 2)).where(g["r2"] > 0)
    F["us_rv_share"] = (g["r2_us"] / g["r2"]).where(g["r2"] > 0)

    F = F.asfreq("D")
    F["avg_sz_z"] = rolling_z(F["avg_sz_log"])
    F["trades_z"] = rolling_z(F["trades_log"])
    F["sz_asym_w"] = F["sz_asym_d"].rolling(7, min_periods=4).mean()
    F["down_vol_w"] = F["down_vol_d"].rolling(7, min_periods=4).mean()
    return F.replace([np.inf, -np.inf], np.nan)


def _pinball(y: np.ndarray, q: np.ndarray, lv: float) -> float:
    return float(np.mean((lv - (y < q)) * (y - q)))


def _select_qr_alpha(Ftr: np.ndarray, ztr: np.ndarray, lv: float, q0: float) -> float:
    """Dobór kary L1 w regresji kwantylowej na chronologicznych blokach (ostatnie 30% jako walidacja)."""
    n = len(ztr)
    if n < 300:
        return 0.0
    cuts = [int(n * 0.70), int(n * 0.85)]
    best_a, best_s = 0.0, np.inf
    for alpha in ALPHA_GRID:
        scores = []
        for c in cuts:
            va_end = min(c + max(int(n * 0.15), 30), n)
            if va_end - c < 20:
                continue
            qr = QuantileRegressor(quantile=lv, alpha=alpha, solver="highs").fit(Ftr[:c], ztr[:c])
            q0_c = float(np.quantile(ztr[:c], lv))
            pred = np.clip(qr.predict(Ftr[c:va_end]), 2 * q0_c, 0.5 * q0_c)
            scores.append(_pinball(ztr[c:va_end], pred, lv))
        s = float(np.mean(scores)) if scores else np.inf
        if s < best_s:
            best_s, best_a = s, alpha
    return best_a


def _tail_quantiles_l1(
    Ftr: np.ndarray,
    ztr: np.ndarray,
    Fse: np.ndarray,
    ratio: dict[float, float],
    use_cv: bool = True,
    fixed_alphas: dict[float, float] | None = None,
):
    """Kwantyle i ES z opcjonalną regularyzacją L1 (bez patrzenia w przyszłość)."""
    Q, alphas = [], {}
    for lv in LEVELS:
        q0 = float(np.quantile(ztr, lv))
        if fixed_alphas is not None:
            alpha = float(fixed_alphas[lv])
        else:
            alpha = _select_qr_alpha(Ftr, ztr, lv, q0) if use_cv else 0.0
        alphas[lv] = alpha
        qr = QuantileRegressor(quantile=lv, alpha=alpha, solver="highs").fit(Ftr, ztr)
        Q.append(np.clip(qr.predict(Fse), 2 * q0, 0.5 * q0))
    Q_arr = np.sort(np.column_stack(Q), axis=1)
    E_arr = np.sort(Q_arr * np.array([ratio[lv] for lv in LEVELS]), axis=1)
    return (
        {lv: Q_arr[:, i] for i, lv in enumerate(LEVELS)},
        {lv: E_arr[:, i] for i, lv in enumerate(LEVELS)},
        alphas,
    )


def _run_model(
    X: pd.DataFrame,
    y1: pd.Series,
    rn: pd.Series,
    refits: list[pd.Timestamp],
    ends: list[pd.Timestamp],
    model_name: str,
    scale_cols: list[str],
    scale_kind: str = "ols",
    tail_cols: list[str] | None = None,
    tail_l1_cv: bool = False,
) -> tuple[pd.DataFrame, list[dict]]:
    """Miesięczne prognozy OOS (okno rozszerzające) dla pojedynczej specyfikacji.
    Jeśli tail_l1_cv=True, kara L1 jest dobierana raz w roku (na początku roku, jak w model_variants.py)."""
    idx = X.index
    frames, meta = [], []
    cached_year: int | None = None
    cached_alphas: dict[float, float] | None = None
    for R, Rn in zip(refits, ends):
        train = idx <= R - pd.Timedelta(days=2)
        seg = (idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2))
        fdates = idx[seg] + pd.Timedelta(days=1)
        ok = train & y1.notna().to_numpy()
        if scale_kind == "ridge":
            m = RidgeScaled(scale_cols).fit(X[ok], y1[ok].to_numpy())
        else:
            m = OLS(scale_cols).fit(X[ok], y1[ok].to_numpy())
        s_tr = np.sqrt(m.predict_var(X[train]))
        z_raw = (rn[train] / s_tr).to_numpy()
        keep = np.isfinite(z_raw)
        ztr = z_raw[keep]
        sig = np.sqrt(m.predict_var(X[seg]))
        var, es, ratio = {}, {}, {}
        for lv in LEVELS:
            q = float(np.quantile(ztr, lv))
            e = float(ztr[ztr <= q].mean())
            var[lv], es[lv], ratio[lv] = sig * q, sig * e, e / q
        if tail_cols is None:
            frames.append(V._rows(fdates, model_name, rn[seg].to_numpy(), sig, var, es))
        else:
            F = X[tail_cols]
            mu, sd = F[train].mean(), F[train].std().replace(0, 1).fillna(1)
            Ftr = ((F[train] - mu) / sd).fillna(0).to_numpy()[keep]
            Fse = ((F[seg] - mu) / sd).fillna(0).to_numpy()
            if tail_l1_cv:
                if cached_year != R.year:
                    cached_alphas = {
                        lv: _select_qr_alpha(Ftr, ztr, lv, float(np.quantile(ztr, lv)))
                        for lv in LEVELS
                    }
                    cached_year = R.year
                Q, E, alphas = _tail_quantiles_l1(Ftr, ztr, Fse, ratio, use_cv=False, fixed_alphas=cached_alphas)
                meta.append({"date": str(R.date()), **{f"a_{lv:g}": alphas[lv] for lv in LEVELS}})
            else:
                Q, E, _ = _tail_quantiles_l1(Ftr, ztr, Fse, ratio, use_cv=False)
            frames.append(V._rows(
                fdates, model_name, rn[seg].to_numpy(), sig,
                {lv: sig * Q[lv] for lv in LEVELS},
                {lv: sig * E[lv] for lv in LEVELS},
            ))
    print(f"  gotowy: {model_name}", flush=True)
    return pd.concat(frames, ignore_index=True).dropna(subset=["r"]), meta


def midnight_excluded_targets(skip_minutes: int, k: pd.DataFrame | None = None) -> pd.DataFrame:
    """Dla dnia informacji t: zwrot (%) i log wariancji (%^2) od 00:00+skip_minutes UTC do 24:00 UTC dnia t+1."""
    if k is None:
        k = pd.read_parquet(BTC_5M, columns=["ts", "close"])
    s = k.sort_values("ts").drop_duplicates("ts").set_index("ts")["close"]
    if s.index.tz is not None:
        s.index = s.index.tz_convert("UTC").tz_localize(None)
    s = s.asfreq("5min")
    lp = np.log(s)
    r5 = 100.0 * lp.diff()
    bars = int(round((24 * 60 - skip_minutes) / 5))
    rv = (r5 ** 2).rolling(bars, min_periods=int(0.9 * bars)).mean() * bars

    days = pd.date_range(s.index.min().normalize(), s.index.max().normalize(), freq="D")
    # świeca oznaczona początkiem: ostatnia świeca doby t+1 ma timestamp 23:55
    end_ts = days + pd.Timedelta(days=2) - pd.Timedelta(minutes=5)
    beg_ts = days + pd.Timedelta(days=1, minutes=skip_minutes) - pd.Timedelta(minutes=5)
    f = lp.ffill(limit=6)
    ret = 100.0 * (f.reindex(end_ts).to_numpy() - f.reindex(beg_ts).to_numpy())
    y = np.log(rv.reindex(end_ts).to_numpy())
    return pd.DataFrame({"r": ret, "y": y}, index=days).replace([np.inf, -np.inf], np.nan)


def _eval_pair(loss_a: pd.Series, loss_b: pd.Series, per: str, model: str, ref: str, metric: str, kind: str = "") -> dict:
    from src.regimes.evaluation import diebold_mariano
    j = pd.concat([loss_a, loss_b], axis=1, keys=["a", "b"]).dropna()
    t = diebold_mariano(j["a"], j["b"])
    return {
        "okres": per, "test": kind, "miara": metric, "model": model, "odniesienie": ref, "n": int(len(j)),
        "zmiana_pct": float(100.0 * (j["a"].mean() / j["b"].mean() - 1.0)),
        "t": float(t["DM"]), "p_jednostronne": float(norm.cdf(t["DM"])), "p_dwustronne": float(t["p"]),
    }


def _joint_fz0(L: dict[float, pd.DataFrame], m: str, b: str, when) -> tuple[pd.Series, pd.Series]:
    xa, xb = [], []
    for lv in LEVELS:
        x = L[lv][[m, b]].dropna()
        x = x[when(x.index)]
        mean_b = x[b].mean()
        xa.append(x[m] / mean_b)
        xb.append(x[b] / mean_b)
    return sum(xa) / len(LEVELS), sum(xb) / len(LEVELS)


def main() -> None:
    from src.regimes.evaluation import qlike
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    a = ap.parse_args()
    t0 = time.time()

    data = _data()
    X, groups, y1, rn, refits, ends = data
    X = X.copy()

    k5 = pd.read_parquet(BTC_5M, columns=["ts", "close", "volume_usdt", "trades"])
    S_feat = intraday_features(k5[["ts", "close"]]).reindex(X.index)
    for c in S_feat:
        X[c] = S_feat[c]
    X["q_x_har"] = X["q_d"] * X["har_d"]

    M_feat = orderflow_features(k5).reindex(X.index)
    for c in MICRO_COLS:
        X[c] = M_feat[c]

    print("Braki cech mikro:", X[MICRO_COLS].isna().mean().round(4).to_dict())
    corr_check = X[MICRO_COLS + ["q_d", "rsneg_d", "jump_d", "volume_z", "div_rozrzut"]].corr()[MICRO_COLS].round(2)
    print("Korelacje cech mikro:\n", corr_check.to_string())

    base = groups["har"] + groups["rynek"]
    core = list(V.CORE)
    strong = base + STRONG
    micro_no_zf = ["sz_asym_d", "sz_asym_w", "down_vol_w", "rv_conc_d", "us_rv_share"]

    specs = [
        ("HAR + rynek", base, "ols", None, False),
        ("HAR+ (stronger_base)", strong, "ols", None, False),
        ("HAR + rynek + mikro", base + MICRO_COLS, "ols", None, False),
        ("HAR + rynek + mikro (bezskal.)", base + micro_no_zf, "ols", None, False),
        ("HAR+ + mikro", strong + MICRO_COLS, "ols", None, False),
        ("HAR+ + mikro (Ridge)", strong + MICRO_COLS, "ridge", None, False),
        ("HAR + rynek, ogon: mikro", base, "ols", MICRO_TAIL, False),
        ("HAR + rynek, ogon: mikro (L1)", base, "ols", MICRO_TAIL, True),
        ("H8 (baza)", base + core, "ols", core, False),
        ("H8 (ogon L1)", base + core, "ols", core, True),
        ("H8 + mikro w skali", base + core + MICRO_COLS, "ols", core, False),
        ("H8 + mikro w skali i ogonie", base + core + MICRO_COLS, "ols", core + MICRO_TAIL, False),
        ("H8 + mikro w skali i ogonie (L1)", base + core + MICRO_COLS, "ols", core + MICRO_TAIL, True),
        ("HAR+ + warstwy, ogon: warstwy", strong + core, "ols", core, False),
    ]

    results = Parallel(n_jobs=a.jobs)(
        delayed(_run_model)(X, y1, rn, refits, ends, name, sc, sk, tc, tl1)
        for name, sc, sk, tc, tl1 in specs
    )
    all_df = pd.concat([r[0] for r in results], ignore_index=True)
    alpha_logs = {spec[0]: r[1] for spec, r in zip(specs, results) if r[1]}

    # Kontrola zgodności z var_es.parquet dla REF i H8
    if os.path.exists(VAR_ES):
        old = pd.read_parquet(VAR_ES)
        for old_name, new_name in ((REF, "HAR + rynek"), (TAIL, "H8 (baza)")):
            o = old[old["model"] == old_name].set_index("date")["VaR0.025"]
            n = all_df[all_df["model"] == new_name].set_index("date")["VaR0.025"]
            diff = (n - o).abs()
            print(f"Kontrola zgodności {new_name} vs {old_name}: max={diff.max():.6f}, med={diff.median():.6f}")

    stress = stress_flags(pd.date_range(V.OOS_START, X.index.max(), freq="D"))
    per_map = dict(PERIODS)
    per_map["stres"] = lambda i: stress.reindex(i).fillna(False).astype(bool).to_numpy()

    # Straty QLIKE (skala wariancji)
    v_true = np.exp(y1).copy()
    v_true.index = v_true.index + pd.Timedelta(days=1)
    by_m = {m: g.set_index("date").sort_index() for m, g in all_df.groupby("model")}
    Q = pd.DataFrame({
        m: qlike(v_true.reindex(g.index).to_numpy(), g["sigma"].to_numpy() ** 2)
        for m, g in by_m.items()
    }, index=by_m["HAR + rynek"].index)
    # R2_OOS w log-wariancji
    y_true = np.log(v_true.reindex(Q.index))
    MSE = pd.DataFrame({
        m: (y_true.to_numpy() - np.log(np.maximum(g["sigma"].reindex(Q.index).to_numpy() ** 2, 1e-12))) ** 2
        for m, g in by_m.items()
    }, index=Q.index)

    # Straty FZ0 (ryzyko ogona)
    L = _losses(all_df)

    vol_pairs = [
        ("A główny: mikro vs REF", "HAR + rynek + mikro", "HAR + rynek"),
        ("A: mikro bezskal. vs REF", "HAR + rynek + mikro (bezskal.)", "HAR + rynek"),
        ("A: HAR+ vs REF", "HAR+ (stronger_base)", "HAR + rynek"),
        ("A: HAR+ + mikro vs HAR+", "HAR+ + mikro", "HAR+ (stronger_base)"),
        ("A: HAR+ + mikro Ridge vs HAR+", "HAR+ + mikro (Ridge)", "HAR+ (stronger_base)"),
        ("A: HAR+ + mikro Ridge vs REF", "HAR+ + mikro (Ridge)", "HAR + rynek"),
    ]
    fz_pairs = [
        ("B skala: mikro vs REF", "HAR + rynek + mikro", "HAR + rynek"),
        ("B skala: mikro bezskal. vs REF", "HAR + rynek + mikro (bezskal.)", "HAR + rynek"),
        ("B skala: HAR+ + mikro Ridge vs REF", "HAR+ + mikro (Ridge)", "HAR + rynek"),
        ("B skala: HAR+ + mikro Ridge vs HAR+", "HAR+ + mikro (Ridge)", "HAR+ (stronger_base)"),
        ("B ogon: tylko mikro vs REF", "HAR + rynek, ogon: mikro", "HAR + rynek"),
        ("B ogon: tylko mikro (L1) vs REF", "HAR + rynek, ogon: mikro (L1)", "HAR + rynek"),
        ("B kontrola: H8 vs REF", "H8 (baza)", "HAR + rynek"),
        ("B główny: H8 (ogon L1) vs H8", "H8 (ogon L1)", "H8 (baza)"),
        ("B: H8 (ogon L1) vs REF", "H8 (ogon L1)", "HAR + rynek"),
        ("B: H8 + mikro w skali vs H8", "H8 + mikro w skali", "H8 (baza)"),
        ("B: H8 + mikro w skali i ogonie vs H8", "H8 + mikro w skali i ogonie", "H8 (baza)"),
        ("B: H8 + mikro w skali i ogonie (L1) vs H8", "H8 + mikro w skali i ogonie (L1)", "H8 (baza)"),
        ("B: H8 + mikro w skali i ogonie (L1) vs REF", "H8 + mikro w skali i ogonie (L1)", "HAR + rynek"),
        ("B: HAR+ + warstwy vs H8", "HAR+ + warstwy, ogon: warstwy", "H8 (baza)"),
    ]

    rows = []
    for per, when in per_map.items():
        for kind, m, b in vol_pairs:
            qq = Q[when(Q.index)][[m, b]].dropna()
            rows.append(_eval_pair(qq[m], qq[b], per, m, b, "QLIKE", kind))
            mm = MSE[when(MSE.index)][[m, b]].dropna()
            rows.append(_eval_pair(mm[m], mm[b], per, m, b, "log-MSE", kind))
        for kind, m, b in fz_pairs:
            la, lb = _joint_fz0(L, m, b, when)
            rows.append(_eval_pair(la, lb, per, m, b, "FZ0", kind))

    # --- Część C: diagnostyka północy UTC (wykluczenie 00:00–00:15 i 00:00–01:00 UTC) ---
    diag_rows = []
    for skip in (0, 15, 60):
        W = midnight_excluded_targets(skip, k5[["ts", "close"]]).reindex(X.index)
        d_base, _ = _run_model(X, W["y"], W["r"], refits, ends, "REF", base, "ols", None, False)
        d_h8, _ = _run_model(X, W["y"], W["r"], refits, ends, "H8", base + core, "ols", core, False)
        Ld = _losses(pd.concat([d_base, d_h8], ignore_index=True))
        for per in ("po ETF", "2021–2026", "przed ETF", "test 2025–2026"):
            la, lb = _joint_fz0(Ld, "H8", "REF", per_map[per])
            r = _eval_pair(la, lb, per, f"H8 (bez pierwszych {skip} min)", "REF", "FZ0", f"C: skip={skip}m")
            r["skip_min"] = skip
            r["r_sd_pct"] = float(d_base.set_index("date").loc[per_map[per](d_base.set_index("date").index), "r"].std())
            diag_rows.append(r)

    # Podsumowanie wybranych kar L1 w ogonie H8
    a_summary = {}
    for k, lst in alpha_logs.items():
        if lst:
            adf = pd.DataFrame(lst)
            a_summary[k] = {c: adf[c].value_counts().sort_index().to_dict() for c in adf.columns if c.startswith("a_")}

    # Przekroczenia VaR (kalibracja) po ETF
    cov = []
    for m in by_m:
        g = by_m[m]
        g = g[g.index >= ETF]
        for lv in LEVELS:
            cov.append({
                "model": m, "poziom": lv,
                "przekroczenia_pct": float(100.0 * (g["r"] <= g[f"VaR{lv:g}"]).mean()),
            })

    # Wydruk czytelnych tabel
    R = pd.DataFrame(rows)
    pd.set_option("display.width", 240)
    pd.set_option("display.max_rows", 200)
    for met in ("QLIKE", "log-MSE", "FZ0"):
        sub = R[(R["miara"] == met) & (R["okres"].isin(["2021–2026", "przed ETF", "po ETF", "test 2025–2026", "stres"]))].copy()
        sub["wynik"] = [f"{z:+.2f}% (p={p:.3f})" for z, p in zip(sub["zmiana_pct"], sub["p_jednostronne"])]
        print(f"\n=== {met} ===")
        print(sub.pivot_table(index="test", columns="okres", values="wynik", aggfunc="first", sort=False)[
            ["2021–2026", "przed ETF", "po ETF", "test 2025–2026", "stres"]
        ].to_string())

    print("\n=== DIAGNOSTYKA C: Północ UTC (wykluczenie pierwszych k minut doby t+1) ===")
    DD = pd.DataFrame(diag_rows)
    DD["wynik"] = [f"{z:+.2f}% (p={p:.3f}, sd={sd:.2f})" for z, p, sd in zip(DD["zmiana_pct"], DD["p_jednostronne"], DD["r_sd_pct"])]
    print(DD.pivot_table(index="skip_min", columns="okres", values="wynik", aggfunc="first")[
        ["2021–2026", "przed ETF", "po ETF", "test 2025–2026"]
    ].to_string())

    print("\n=== Dobrane kary L1 w ogonie (liczba miesięcy) ===")
    print(json.dumps(a_summary, ensure_ascii=False, indent=2))

    # Zapis wyników (bez nadpisywania istniejących plików projektu)
    payload = {
        "micro_cols": MICRO_COLS,
        "micro_tail": MICRO_TAIL,
        "alpha_grid": list(ALPHA_GRID),
        "missing_share": {c: float(X[c].isna().mean()) for c in MICRO_COLS},
        "corr": corr_check.to_dict(),
        "tests": rows,
        "midnight_diag": diag_rows,
        "alpha_summary": a_summary,
        "coverage_post_etf": cov,
        "elapsed_s": float(time.time() - t0),
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1, default=float)
    print(f"\nGotowe w {time.time() - t0:.1f} s -> {OUT}")


if __name__ == "__main__":
    main()
