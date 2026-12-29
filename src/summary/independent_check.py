"""Niezależne powtórzenie trzech głównych wyników (H8, H5, H3) kodem napisanym od nowa.

Cel: wykryć błędy w kodzie, a nie dostać nowy wynik. Skrypt nie importuje niczego z projektu: czyta ten sam panel i te same surowe dane,
a wszystko inne (indeksy grup, zmienne, regresje, kwantyle, straty, filtr reżimów, okna 5-minutowe, błędy standardowe) liczy własnym kodem.
Nie jest to nowy test hipotez, więc nie trafia do rejestru. Nie sprawdza też samych danych (ceny, sentyment) - od tego są osobne kontrole.

Uruchomienie z katalogu głównego repo (części są niezależne, można je puścić równolegle):
    python -m src.summary.independent_check --part h8|h5|h3
Wynik: data/processed/summary/independent_<część>.json
"""
import argparse
import json
import math
import os

import numpy as np
import pandas as pd
from numba import njit
from scipy import optimize, sparse, stats

PANEL = "data/processed/sentiment_panel.parquet"
OUT = os.path.join("data", "processed", "summary")
ETF = pd.Timestamp("2024-01-11")
START = pd.Timestamp("2018-02-01")
SPEC = {  # grupa: (kolumna, znak, przekształcenie, czy przenosić sesje na weekend)
    "T": [("fng_value", 1, "avg", 0), ("all_acc_ls", 1, "ln", 0), ("margin_long_share", 1, "avg", 0), ("funding_8h_mean", 1, "avg", 0),
          ("binance_funding_8h", 1, "avg", 0), ("kimchi_premium_pct", 1, "avg", 0), ("snt_social", 1, "avg", 0)],
    "W": [("ex_netflow_btc", -1, "sum", 0), ("cdd", -1, "ln", 0), ("lth_spent_share", -1, "avg", 0), ("top_pos_ls", 1, "ln", 0)],
    "I": [("coinbase_premium_pct", 1, "avg", 0), ("cot_assetmgr_net_pct", 1, "avg", 1), ("gbtc_premium_pct", 1, "pre", 1),
          ("etf_flow_total_musd", 1, "sum", 1), ("skew_25d", -1, "avg", 0), ("pc_ratio_log", -1, "avg", 0)]}


def trailing(x: np.ndarray, w: int, need: int, f) -> np.ndarray:
    """f na obecnych wartościach z okna [t-w+1, t]; NaN, gdy jest ich mniej niż need."""
    out = np.full(len(x), np.nan)
    for t in range(len(x)):
        s = x[max(0, t - w + 1):t + 1]
        s = s[~np.isnan(s)]
        if len(s) >= need:
            out[t] = f(s)
    return out


def zpast(x: np.ndarray) -> np.ndarray:
    """(x_t - średnia) / odchylenie z 365 poprzednich dni (bez dnia t), min. 120 wartości, ucięcie do 4."""
    out = np.full(len(x), np.nan)
    for t in range(1, len(x)):
        s = x[max(0, t - 365):t]
        s = s[~np.isnan(s)]
        if len(s) >= 120 and not np.isnan(x[t]):
            out[t] = np.clip((x[t] - s.mean()) / s.std(ddof=1), -4, 4)
    return out


def carry(x: np.ndarray, limit: int) -> np.ndarray:
    out, last, age = x.copy(), np.nan, 0
    for t, v in enumerate(x):
        if np.isnan(v):
            age += 1
            if age <= limit:
                out[t] = last
        else:
            last, age = v, 0
    return out


def panel() -> pd.DataFrame:
    p = pd.read_parquet(PANEL).sort_values("date").set_index("date")
    assert (np.diff(p.index.values) == np.timedelta64(1, "D")).all()
    return p


def moods(p: pd.DataFrame) -> pd.DataFrame:
    g = {}
    for name, items in SPEC.items():
        Z = []
        for col, sign, how, session in items:
            x = p[col].to_numpy(float).copy()
            if session:
                x = carry(x, 4)
            if how == "ln":
                x = np.log(np.where(x > 0, x, np.nan))
            if how == "pre":
                x[p.index >= ETF] = np.nan
            if how == "sum":
                full = trailing(np.nan_to_num(x), 7, 3, np.sum)
                x = np.where(np.isnan(trailing(x, 7, 1, len)), np.nan, full)
                x[:6] = np.nan
            else:
                x = trailing(x, 7, 3, np.mean)
            Z.append(sign * zpast(x))
        Z = np.array(Z)
        n = (~np.isnan(Z)).sum(0)
        g[name] = np.where(n >= 2, np.nansum(Z, 0) / np.maximum(n, 1), np.nan)
    M = np.array([g[k] for k in "TWI"])
    g["D"] = np.sqrt(((M - M.mean(0)) ** 2).mean(0))                # niezgoda: odchylenie trzech indeksów; NaN, gdy brak któregoś
    return pd.DataFrame(g, index=p.index)


# --- H8 -------------------------------------------------------------------------------------------

def quantile_lp(F: np.ndarray, y: np.ndarray, q: float) -> np.ndarray:
    """Regresja kwantylowa przez problem dualny: max y'a przy X'a = (1-q) X'1, 0 <= a <= 1; współczynniki = mnożniki ograniczeń."""
    X = np.column_stack([np.ones(len(y)), F])
    r = optimize.linprog(-y, A_eq=sparse.csr_matrix(X.T), b_eq=(1 - q) * X.sum(0), bounds=(0, 1), method="highs")
    return -r.eqlin.marginals


def nw_t(d: np.ndarray) -> float:
    """Średnia / błąd Neweya-Westa z wagami Bartletta."""
    n, e = len(d), d - d.mean()
    L = int(4 * (n / 100) ** (2 / 9))
    v = e @ e / n + 2 * sum((1 - k / (L + 1)) * (e[k:] @ e[:-k]) / n for k in range(1, L + 1))
    return d.mean() / math.sqrt(v / n)


def h8() -> dict:
    p, g = panel(), None
    g = moods(p)
    v = (100 * p["rv"].to_numpy()) ** 2
    r = 100 * p["log_return"].to_numpy()
    roll = lambda x, w, f: np.array([np.nan if t < w - 1 or np.isnan(x[t - w + 1:t + 1]).any() else f(x[t - w + 1:t + 1]) for t in range(len(x))])
    tomorrow = (p.index.dayofweek.to_numpy() + 1) % 7
    us10 = carry(p["us10y"].to_numpy(float), 4)
    with np.errstate(divide="ignore", invalid="ignore"):
        jump = np.maximum(p["rv"].to_numpy() ** 2 - p["rv_bv"].to_numpy() ** 2, 0) / p["rv"].to_numpy() ** 2
        base = [np.log(v), np.log(trailing(v, 7, 5, np.mean)), np.log(trailing(v, 30, 20, np.mean))] + [(tomorrow == k) * 1.0 for k in range(1, 7)] + [
            np.log(p["dvol_combined"].to_numpy(float)), carry(p["vix_log"].to_numpy(float), 4), r, roll(r, 7, np.sum), roll(r, 30, np.sum), np.minimum(r, 0),
            np.log(np.where(p["range_vol"] > 0, p["range_vol"], np.nan)), trailing(jump, 7, 3, np.mean), zpast(np.log(p["total_volume"].to_numpy(float))),
            np.nan_to_num(p["sp500_ret"].to_numpy(float)), np.nan_to_num(p["dxy_ret"].to_numpy(float)), us10 - np.r_[np.full(5, np.nan), us10[:-5]]]
    base = np.column_stack(base)
    base[~np.isfinite(base)] = np.nan
    F = g[["T", "W", "I", "D"]].to_numpy()
    day = p.index
    y_next, r_next = np.r_[np.log(v[1:]), np.nan], np.r_[r[1:], np.nan]
    first = np.flatnonzero(day >= START)[0]
    LV = (0.01, 0.025, 0.05)
    rec = []
    for m0 in pd.date_range("2021-01-01", day.max(), freq="MS"):
        m1 = m0 + pd.offsets.MonthBegin(1)
        i0, i1 = day.get_indexer([m0])[0], min(day.get_indexer([m1])[0] if m1 <= day.max() else len(day), len(day))
        tr, te = np.arange(first, i0 - 1), np.arange(i0 - 1, i1 - 1)            # cel ostatniego dnia uczącego to dzień przed początkiem miesiąca
        def standard(X):
            mu, sd = np.nanmean(X[tr], 0), np.nanstd(X[tr], 0, ddof=1)
            sd[sd == 0] = 1
            return lambda i: np.nan_to_num((X[i] - mu) / sd)

        def vol(X):
            # średnia i odchylenie tylko z dni, w których znany jest cel - tak jak uczy się regresja
            ok = tr[np.isfinite(y_next[tr])]
            mu, sd = np.nanmean(X[ok], 0), np.nanstd(X[ok], 0, ddof=1)
            A = lambda i: np.column_stack([np.ones(len(i)), np.nan_to_num((X[i] - mu) / sd)])
            b = np.linalg.lstsq(A(ok), y_next[ok], rcond=None)[0]
            smear = np.exp(y_next[ok] - A(ok) @ b).mean()
            return lambda i: np.sqrt(np.exp(A(i) @ b) * smear)
        s_ref, s_big = vol(base), vol(np.column_stack([base, F]))
        z1, z2, f = r_next[tr] / s_ref(tr), r_next[tr] / s_big(tr), standard(F)
        ok = np.isfinite(z2)
        z1 = z1[np.isfinite(z1)]
        Q, E = [], []
        for q in LV:
            u = z2[ok]
            q0 = np.quantile(u, q)
            b = quantile_lp(f(tr)[ok], u, q)
            Q.append(np.clip(b[0] + f(te) @ b[1:], 2 * q0, q0 / 2))
            E.append(u[u <= q0].mean() / q0)
        Q = np.sort(np.array(Q), 0)
        ES = np.sort(Q * np.array(E)[:, None], 0)
        for j, i in enumerate(te):
            row = {"date": day[i + 1], "r": r_next[i]}
            for k, q in enumerate(LV):
                q1 = np.quantile(z1, q)
                row |= {f"a_v{q}": s_ref(te)[j] * q1, f"a_e{q}": s_ref(te)[j] * z1[z1 <= q1].mean(), f"b_v{q}": s_big(te)[j] * Q[k, j], f"b_e{q}": s_big(te)[j] * ES[k, j]}
            rec.append(row)
    D = pd.DataFrame(rec).dropna().set_index("date")

    def loss(m, q):
        hit = (D["r"] <= D[f"{m}_v{q}"]) * 1.0                       # liczba, nie bool: w pandas -True to False
        return -hit * (D[f"{m}_v{q}"] - D["r"]) / (q * D[f"{m}_e{q}"]) + D[f"{m}_v{q}"] / D[f"{m}_e{q}"] + np.log(-D[f"{m}_e{q}"]) - 1
    out = {}
    for name, s in (("po ETF", D.index >= ETF), ("2021–2026", D.index >= D.index[0])):
        A, B = (np.mean([loss(m, q)[s] / loss("a", q)[s].mean() for q in LV], axis=0) for m in "ab")
        t = nw_t(B - A)
        out[name] = {"n": int(s.sum()), "zmiana_pct": float(100 * (B.mean() / A.mean() - 1)), "t": float(t), "p_jednostronne": float(stats.norm.cdf(t))}
    old = pd.read_parquet("data/processed/risk/var_es.parquet")          # porównanie dzień po dniu z prognozami z projektu
    for m, name in (("a", "HAR + rynek"), ("b", "HAR + rynek + warstwy, ogon zależny od niezgody")):
        o = old[old["model"] == name].set_index("date").reindex(D.index)
        out[f"max_roznica_{m}"] = {q: float((o[f"VaR{q:g}"] - D[f"{m}_v{q}"]).abs().max()) for q in LV} | {"ES1": float((o["ES0.01"] - D[f"{m}_e0.01"]).abs().max())}
        out[f"dni_z_roznica_{m}"] = int(((o["VaR0.05"] - D[f"{m}_v0.05"]).abs() > 0.01).sum())
    return out


# --- H5 -------------------------------------------------------------------------------------------

@njit(cache=True)
def two_state(y2, z, w, a, b, nu, c, d, h_start):
    """-log L dwóch równoległych GARCH(1,1)-t z łańcuchem Markowa; P(zostań w k) w dniu t = logit^-1(c_k + d_k * z_{t-1})."""
    T = len(y2)
    h0 = h1 = h_start
    s0, s1 = 1 / (1 + math.exp(-c[0])), 1 / (1 + math.exp(-c[1]))
    q0 = (1 - s1) / (2 - s0 - s1)
    k0 = math.lgamma((nu[0] + 1) / 2) - math.lgamma(nu[0] / 2) - 0.5 * math.log(math.pi * (nu[0] - 2))
    k1 = math.lgamma((nu[1] + 1) / 2) - math.lgamma(nu[1] / 2) - 0.5 * math.log(math.pi * (nu[1] - 2))
    ll = 0.0
    for t in range(T):
        if t > 0:
            h0, h1 = w[0] + a[0] * y2[t - 1] + b[0] * h0, w[1] + a[1] * y2[t - 1] + b[1] * h1
            s0, s1 = 1 / (1 + math.exp(-(c[0] + d[0] * z[t - 1]))), 1 / (1 + math.exp(-(c[1] + d[1] * z[t - 1])))
            q0 = q0 * s0 + (1 - q0) * (1 - s1)
        f0 = math.exp(k0 - 0.5 * math.log(h0) - (nu[0] + 1) / 2 * math.log(1 + y2[t] / ((nu[0] - 2) * h0)))
        f1 = math.exp(k1 - 0.5 * math.log(h1) - (nu[1] + 1) / 2 * math.log(1 + y2[t] / ((nu[1] - 2) * h1)))
        f = q0 * f0 + (1 - q0) * f1
        ll += math.log(max(f, 1e-300))
        q0 = min(max(q0 * f0 / max(f, 1e-300), 1e-12), 1 - 1e-12)
    return -ll


def h5() -> dict:
    p = panel()
    s = pd.DataFrame({"r": 100 * p["log_return"], "D": moods(p)["D"]}).loc[START:]
    s["D"] = s["D"].ffill()
    s = s.dropna()
    y = (s["r"] - s["r"].mean()).to_numpy()
    raw, z = s["r"].to_numpy(), ((s["D"] - s["D"].mean()) / s["D"].std()).to_numpy()
    ex = lambda x: np.exp(np.clip(x, -30, 30))

    def nll(x, y2, tv):
        w, nu = ex(x[0:2]), 2.05 + ex(x[6:8])
        ea, eb = ex(x[2:4]), ex(x[4:6])                               # a, b >= 0 i a + b < 1 dzięki podziałowi na trzy części
        a, b = ea / (1 + ea + eb), eb / (1 + ea + eb)
        v = two_state(y2, z, w, a, b, nu, x[8:10], x[10:12] if tv else np.zeros(2), h_start)
        return v if np.isfinite(v) else 1e10

    def best(y2, tv, starts):
        res = None
        for x0 in starts:
            r = optimize.minimize(nll, x0, args=(y2, tv), method="Nelder-Mead", options={"maxiter": 6000, "maxfev": 6000, "adaptive": True, "xatol": 1e-5, "fatol": 1e-7})
            r = optimize.minimize(nll, r.x, args=(y2, tv), method="L-BFGS-B", options={"maxiter": 2000})
            r = optimize.minimize(nll, r.x, args=(y2, tv), method="Powell", options={"maxiter": 60, "xtol": 1e-6, "ftol": 1e-10})
            if res is None or r.fun < res.fun:
                res = r
        return res
    rng, out = np.random.default_rng(123), {}
    for name, yy in (("zwrot surowy", raw), ("zwrot minus średnia", y)):
        y2 = yy ** 2
        h_start = float(np.var(yy[:30], ddof=1))
        nll.__globals__["h_start"] = h_start
        x0 = np.array([-2.0, 1.0, -1.0, 0.5, 2.5, 1.5, 1.0, 1.0, 3.0, 1.0])
        S = [x0, np.array([-3.0, 2.5, 0.0, 0.0, 3.0, 1.0, 0.5, 2.0, 2.0, 0.0])] + [x0 + rng.normal(0, .7, 10) for _ in range(4)]
        m0 = best(y2, False, S)
        m1 = best(y2, True, [np.r_[m0.x, 0, 0], np.r_[m0.x, -.5, .5], np.r_[m0.x, .5, -.5]] + [np.r_[q, 0, 0] for q in S[:3]])
        m0b = best(y2, False, [m1.x[:10]])
        m0 = m0 if m0.fun <= m0b.fun else m0b
        LR = 2 * (m0.fun - m1.fun)
        x = m1.x
        ea, eb = ex(x[2:4]), ex(x[4:6])
        a, b = ea / (1 + ea + eb), eb / (1 + ea + eb)
        uncond = ex(x[0:2]) / (1 - a - b)
        calm = int(np.argmin(uncond))
        stay = lambda k, zz: 1 / (1 + math.exp(-(x[8 + k] + x[10 + k] * zz)))
        out[name] = {"n": len(y2), "LL_stale": -float(m0.fun), "LL_zalezne": -float(m1.fun), "LR": float(LR), "p": float(stats.chi2.sf(LR, 2)),
                     "wspolczynnik_spokoj": float(x[10 + calm]), "wspolczynnik_burza": float(x[11 - calm]),
                     "dni_spokoju_przy_sredniej": 1 / (1 - stay(calm, 0)), "dni_spokoju_przy_plus1": 1 / (1 - stay(calm, 1))}
    return out


# --- H3 -------------------------------------------------------------------------------------------

def ols_robust(X, y, groups=None):
    """OLS z błędami HC3 albo grupowanymi po zdarzeniu (CR1)."""
    XtX = np.linalg.inv(X.T @ X)
    b = XtX @ X.T @ y
    e = y - X @ b
    if groups is None:
        lev = np.einsum("ij,jk,ik->i", X, XtX, X)
        meat = (X * ((e / (1 - lev)) ** 2)[:, None]).T @ X
    else:
        G = np.unique(groups)
        S = np.array([X[groups == k].T @ e[groups == k] for k in G])
        meat = S.T @ S * len(G) / (len(G) - 1) * (len(y) - 1) / (len(y) - X.shape[1])
    se = np.sqrt(np.diag(XtX @ meat @ XtX))
    return b, se, 2 * stats.norm.sf(np.abs(b / se))


def h3() -> dict:
    c = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "open", "close"])
    c["ts"] = pd.to_datetime(c["ts"])
    c = c.drop_duplicates("ts").set_index("ts").sort_index()
    ev = pd.read_parquet("data/raw/events/macro_releases.parquet")[["date", "series"]].rename(columns={"series": "typ"}).assign(godz="08:30")
    f = pd.read_parquet("data/raw/text/fomc_statements.parquet")
    ev = pd.concat([ev, f.loc[~f["unscheduled"].astype(bool), ["date"]].assign(typ="fomc", godz="14:00")])
    ev["date"] = pd.to_datetime(ev["date"])
    ev = ev[ev["date"] >= "2018-01-01"]
    t = pd.to_datetime(ev["date"].dt.strftime("%Y-%m-%d ") + ev["godz"]).dt.tz_localize("America/New_York").dt.tz_convert("UTC").dt.tz_localize(None)
    ev["t"] = t
    at = lambda s, minutes: s.reindex(ev["t"] + pd.Timedelta(minutes=minutes)).to_numpy()
    for name, a, b in (("przed", -15, -5), ("r15", 0, 10), ("r60", 0, 55)):      # otwarcie pierwszej i zamknięcie ostatniej świecy okna
        ev[name] = 100 * (at(c["close"], b) / at(c["open"], a) - 1)
    y2 = pd.read_parquet("data/raw/market/dgs2_daily.parquet").sort_values("date")
    y2["bp"] = 100 * (y2["dgs2"] - y2["dgs2"].shift())
    ev = ev.merge(y2[["date", "bp"]], on="date").dropna(subset=["r15", "bp"]).reset_index(drop=True)
    ev["up"], ev["down"] = np.maximum(ev["bp"], 0) / 10, np.minimum(ev["bp"], 0) / 10
    out = {"n_wierszy": len(ev), "n_roznych_godzin": int(ev["t"].nunique()), "typy": ev["typ"].value_counts().to_dict()}

    def run(d, col, groups=None, w=True):
        k = d[col].notna().to_numpy()
        d = d[k]
        T = sorted(d["typ"].unique())[1:] if w else []
        X = np.column_stack([np.ones(len(d)), d["up"], d["down"]] + [(d["typ"] == q) * 1.0 for q in T])
        b, se, pv = ols_robust(X, d[col].to_numpy(), d["t"].to_numpy() if groups else None)
        return {"n": len(d), "jastrzebie_na_10pb": float(b[1]), "p": float(pv[1]), "golebie_na_10pb": float(b[2]), "p_golebie": float(pv[2])}
    out["jak w pracy (HC3)"] = {k: run(ev, k) for k in ("przed", "r15", "r60")}
    out["błędy grupowane po godzinie publikacji"] = {k: run(ev, k, True) for k in ("przed", "r15", "r60")}
    one = ev.groupby("t", as_index=False).agg(typ=("typ", lambda s: "+".join(sorted(s))), **{k: (k, "first") for k in ("przed", "r15", "r60", "up", "down", "bp")})
    out["jeden wiersz na godzinę"] = {k: run(one, k, w=False) for k in ("przed", "r15", "r60")}
    for lab, m in (("jastrzębie dni (>= 1 pb)", ev["bp"] >= 1), ("gołębie dni (<= -1 pb)", ev["bp"] <= -1)):
        a, b = ev.loc[m, "r15"], one.loc[one["bp"] >= 1 if "jast" in lab else one["bp"] <= -1, "r15"]
        out[lab] = {"n": len(a), "srednia_pct": float(a.mean()), "p": float(stats.ttest_1samp(a, 0).pvalue), "n_godzin": len(b), "srednia_godzin": float(b.mean()),
                    "p_godzin": float(stats.ttest_1samp(b, 0).pvalue)}
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--part", choices=["h8", "h5", "h3"], required=True)
    a = ap.parse_args()
    res = {"h8": h8, "h5": h5, "h3": h3}[a.part]()
    os.makedirs(OUT, exist_ok=True)
    json.dump(res, open(os.path.join(OUT, f"independent_{a.part}.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))
