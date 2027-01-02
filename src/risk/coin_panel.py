"""Czy niezgoda dużych graczy i tłumu zapowiada głębokie spadki na wielu monetach naraz? Jeden test, zasady w thesis/raport/plan_testu_wielu_monet.md.

Model odniesienia i rozszerzony mają tę samą postać co w H8 (src.risk.var_es), tylko wspólną dla wszystkich monet:
  - zmienność na jutro: log RV na RV z dnia, tygodnia i miesiąca tej monety, tych samych średnich całego rynku i dzisiejszym zwrocie (spadek i wielkość ruchu);
  - VaR i ES (1%, 2,5%, 5%): zmienność razy kwantyl standaryzowanych zwrotów z próby uczącej;
  - rozszerzenie: miejsce monety w dzisiejszej kolejności według niezgody (u od -0,5 do 0,5) w równaniu zmienności i w kwantylu (regresja kwantylowa, ograniczenie 0,5-2x).
Uczenie na rosnącym oknie, co miesiąc od nowa.

    python -m src.risk.coin_panel --power          # szansa wykrycia, na SZTUCZNYM sygnale (prawdziwy nie jest wczytywany)
    python -m src.risk.coin_panel --freeze         # po zgodzie: zapisuje datę i sumy SHA-256 planu oraz kodu
    python -m src.risk.coin_panel --run            # test główny; działa tylko po --freeze i tylko z niezmienionym planem i kodem
Wyniki: data/processed/risk/coin_panel_power.json, coin_panel.json
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import os
import time

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.stats import norm

from src.divergence.index import rolling_z

RAW = os.path.join("data", "raw", "market", "positioning_panel")
OUT = os.path.join("data", "processed", "risk")
PLAN = os.path.join("thesis", "raport", "plan_testu_wielu_monet.md")
CONSENT = os.path.join("thesis", "raport", "plan_testu_wielu_monet_zgoda.json")
MIN_EFFECT = 5.0                                  # %: o tyle głębszy VaR 5% w górnej piątej części niż w dolnej, żeby efekt miał znaczenie praktyczne
LEVELS = (0.01, 0.025, 0.05)
OOS = pd.Timestamp("2024-01-01")
END = pd.Timestamp("2026-12-31")
MIN_HOURS, MIN_READS, MIN_COINS, MAX_GAP = 20, 144, 30, pd.Timedelta("48h")
SIGNAL_FROM = pd.Timestamp("2023-04-15")          # 120 dni po pierwszym ciągłym dniu danych (połowa 12.2022)


# --- dane ---------------------------------------------------------------------------------------------------------------------
def coin_days(k: pd.DataFrame) -> pd.DataFrame:
    """Świece godzinowe -> dzień UTC: zwrot log (%), RV z godzin i numer życia monety (przerwa > 48 h = nowa moneta pod starym symbolem)."""
    k = k[k["quote_volume"] > 0].sort_values("open_time")
    life = (k["open_time"].diff() > MAX_GAP).cumsum()
    lr = 100 * np.log(k["close"]).groupby(life).diff()
    d = pd.DataFrame({"date": k["open_time"].dt.normalize(), "life": life, "lr2": lr ** 2, "close": k["close"], "qv": k["quote_volume"]})
    g = d.groupby(["life", "date"])
    o = pd.DataFrame({"rv": g["lr2"].sum(min_count=1), "close": g["close"].last(), "hours": g.size(), "qv": g["qv"].sum()}).reset_index()
    parts = []
    for lf, x in o.groupby("life"):
        x = x.set_index("date").asfreq("D")
        x["life"] = lf
        x["r"] = 100 * np.log(x["close"]).diff()
        bad = ~(x["hours"] >= MIN_HOURS)
        x.loc[bad, ["rv", "r"]] = np.nan
        x["rv"] = x["rv"].where(x["rv"] > 0)
        parts.append(x)
    return pd.concat(parts)


def prices(files=None) -> dict[str, pd.DataFrame]:
    """Macierze dzień x moneta. Klucz kolumny: symbol albo symbol#1, gdy symbol wrócił po przerwie."""
    C = {}
    for f in sorted(files or glob.glob(os.path.join(RAW, "klines", "*.parquet"))):
        k = pd.read_parquet(f)
        if not len(k) or (k["quote_volume"] > 0).sum() < 24:
            continue
        for lf, x in coin_days(k).groupby("life"):
            C[os.path.basename(f)[:-8] + (f"#{int(lf)}" if lf else "")] = x
    return {c: pd.DataFrame({s: x[c] for s, x in C.items()}).sort_index().loc[:END] for c in ("r", "rv", "qv")}


def disagreement(P: dict, signed: bool = False) -> pd.DataFrame:
    """PRAWDZIWY sygnał: |z(duzi) - z(wszyscy)|, przekształcenia jak w H8 (log, średnia 7 dni, z-score z poprzednich 365 dni, min. 120)."""
    out = {}
    for c in P["r"]:
        sym = c.split("#")[0]
        m = pd.read_parquet(os.path.join(RAW, "metrics", f"{sym}.parquet"))
        if not len(m):
            continue
        m = m.set_index("date").reindex(P["r"].index)
        m = m.where(P["r"][c].notna())                                          # tylko dni, w których moneta żyje pod tym numerem
        ok = (m["n_top"] >= MIN_READS) & (m["n_all"] >= MIN_READS)
        z = {v: rolling_z(np.log(m[v].where(ok)).rolling(7, min_periods=3).mean()) for v in ("top_pos_ls", "all_acc_ls")}
        out[c] = z["top_pos_ls"] - z["all_acc_ls"] if signed else (z["top_pos_ls"] - z["all_acc_ls"]).abs()
    return pd.DataFrame(out).reindex(columns=P["r"].columns)


def rank(S: pd.DataFrame) -> pd.DataFrame:
    """Miejsce w kolejności danego dnia, od -0,5 do 0,5; brak sygnału albo mniej niż 30 monet = 0 (prognoza jak bez sygnału)."""
    n = S.notna().sum(axis=1)
    u = (S.rank(axis=1) - 0.5).div(n, axis=0) - 0.5
    return u.where(n >= MIN_COINS, other=np.nan).fillna(0.0)


# --- modele -------------------------------------------------------------------------------------------------------------------
def features(P: dict) -> np.ndarray:
    lv = np.log(P["rv"])
    w, m = np.log(P["rv"].rolling(7, min_periods=5).mean()), np.log(P["rv"].rolling(30, min_periods=24).mean())
    s = np.sqrt(P["rv"].rolling(30, min_periods=24).mean())
    mk = [pd.DataFrame(np.repeat(x.mean(axis=1).to_numpy()[:, None], x.shape[1], 1), x.index, x.columns) for x in (lv, w, m)]
    z = (P["r"] / s).clip(-5, 5)
    return np.stack([x.to_numpy() for x in (lv, w, m, *mk, z.clip(upper=0), z.abs())], axis=2)


def qfit(z: np.ndarray, u: np.ndarray, lv: float) -> tuple[float, float]:
    """Regresja kwantylowa z ~ a + b u. Dla danego b najlepsze a to kwantyl z - b u, więc wystarczy szukać b (funkcja wypukła)."""
    k = max(int(np.ceil(lv * len(z))) - 1, 0)

    def f(b):
        e = z - b * u
        a = np.partition(e, k)[k]
        e = e - a
        return float(np.mean(e * (lv - (e < 0)))), a
    lo, hi, g = -6.0, 6.0, (np.sqrt(5) - 1) / 2
    c, d = hi - g * (hi - lo), lo + g * (hi - lo)
    fc, fd = f(c)[0], f(d)[0]
    for _ in range(28):
        if fc < fd:
            hi, d, fd = d, c, fc
            c = hi - g * (hi - lo)
            fc = f(c)[0]
        else:
            lo, c, fc = c, d, fd
            d = lo + g * (hi - lo)
            fd = f(d)[0]
    b = (lo + hi) / 2
    return f(b)[1], b


def fz0(r, v, e, lv):
    return (r <= v) * (r - v) / (lv * e) + v / e + np.log(-e) - 1


def evaluate(r: np.ndarray, rv: np.ndarray, F: np.ndarray, dates: pd.DatetimeIndex, U: np.ndarray | None) -> dict:
    """Straty dzień x moneta x poziom i przekroczenia. U=None: model odniesienia. Wiersz t = dzień, z którego prognozujemy t+1."""
    T, N = r.shape
    X = F if U is None else np.concatenate([F, U[:, :, None]], axis=2)
    y, rn = np.full((T, N), np.nan), np.full((T, N), np.nan)
    y[:-1], rn[:-1] = np.log(rv[1:]), r[1:]
    ok = np.isfinite(X).all(2) & np.isfinite(y) & np.isfinite(rn) & np.asarray(dates >= SIGNAL_FROM)[:, None]
    L, V, slopes = np.full((T, N, 3), np.nan), np.full((T, N, 3), np.nan), []
    for R in pd.date_range(OOS, dates[-1], freq="MS"):
        tr = ok & np.asarray(dates <= R - pd.Timedelta(days=2))[:, None]
        sg = ok & np.asarray((dates >= R - pd.Timedelta(days=1)) & (dates <= R + pd.offsets.MonthEnd(0) - pd.Timedelta(days=1)))[:, None]
        if not sg.any():
            continue
        A = np.column_stack([np.ones(tr.sum()), X[tr]])
        b = np.linalg.lstsq(A.T @ A, A.T @ y[tr], rcond=None)[0]
        res = y[tr] - A @ b
        sm = np.mean(np.exp(res))
        s_tr = np.sqrt(np.exp(A @ b) * sm)
        s = np.sqrt(np.exp(np.column_stack([np.ones(sg.sum()), X[sg]]) @ b) * sm)
        z = rn[tr] / s_tr
        Q, E, sl = [], [], [b[-1] if U is not None else 0.0]
        for lv in LEVELS:
            q0 = np.quantile(z, lv)
            e0 = z[z <= q0].mean() / q0
            if U is None:
                q = np.full(len(s), q0)
            else:
                a, c = qfit(z, U[tr], lv)
                q = np.clip(a + c * U[sg], 2 * q0, 0.5 * q0)
                sl.append(c / q0)                                                # > 0: większa niezgoda = głębszy ogon
            Q.append(q)
            E.append(q * e0)
        Q, E = np.sort(np.column_stack(Q), axis=1), np.sort(np.column_stack(E), axis=1)
        for j, lv in enumerate(LEVELS):
            v, e = s * Q[:, j], s * E[:, j]
            L[:, :, j][sg], V[:, :, j][sg] = fz0(rn[sg], v, e, lv), v
        slopes.append(sl)
    return {"L": L, "V": V, "rn": rn, "slopes": np.array(slopes)}


def compare(a: dict, ref: dict, dates: pd.DatetimeIndex, mask: np.ndarray | None = None) -> dict:
    """Średnia po monetach w dniu, potem jeden szereg dzienny i test Diebolda-Mariano z błędem HAC (jednostronnie: rozszerzenie lepsze)."""
    d, n = np.zeros(len(dates)), 0
    good = np.isfinite(a["L"]).all(2) & np.isfinite(ref["L"]).all(2)
    if mask is not None:
        good &= mask
    day = good.sum(1) >= MIN_COINS
    for j in range(3):
        la, lr = (np.where(good, x["L"][:, :, j], 0).sum(1)[day] / good.sum(1)[day] for x in (a, ref))
        d_j = (la - lr) / lr.mean()
        d = d_j if n == 0 else d + d_j
        n += 1
    d = d / n
    c = d - d.mean()
    lags = int(np.floor(4 * (len(d) / 100) ** (2 / 9)))
    v = c @ c / len(c) + sum(2 * (1 - k / (lags + 1)) * (c[k:] @ c[:-k]) / len(c) for k in range(1, lags + 1))
    se = float(np.sqrt(v / len(c)))
    return {"dni": int(day.sum()), "monet_dziennie": float(good.sum(1)[day].mean()), "zmiana_pct": 100 * float(d.mean()), "blad_pct": 100 * se, "t": float(d.mean() / se), "p": float(norm.cdf(d.mean() / se))}


# --- szansa wykrycia, na sztucznym sygnale --------------------------------------------------------------------------------------
def fake_rank(shape, alive: np.ndarray, rng, phi: float = 0.97) -> np.ndarray:
    e = rng.standard_normal(shape)
    x = np.zeros(shape)
    for t in range(shape[0]):
        x[t] = (phi * x[t - 1] if t else 0) + np.sqrt(1 - phi ** 2 if t else 1) * e[t]
    return rank(pd.DataFrame(np.abs(x - np.roll(x, 1, axis=1))).where(alive)).to_numpy()


def _power_one(seed: int, c: float, r, rv, F, dates) -> dict:
    """Wszczepiony efekt: jutrzejszy spadek (nie wzrost) monety jest (1 + c u) razy głębszy. c = 0,2: o ok. 17% głębszy w górnej piątej części niż w dolnej."""
    rng = np.random.default_rng(seed)
    U = fake_rank(r.shape, np.isfinite(r) & np.isfinite(rv), rng)
    r2 = r.copy()
    r2[1:] = np.where(r[1:] < 0, r[1:] * (1 + c * U[:-1]), r[1:])
    return {"c": c, **compare(evaluate(r2, rv, F, dates, U), evaluate(r2, rv, F, dates, None), dates)}


def power(jobs: int, reps: int) -> None:
    P = prices()
    r, rv, F, dates = P["r"].to_numpy(), P["rv"].to_numpy(), features(P), P["r"].index
    T = pd.DataFrame(Parallel(n_jobs=jobs)(delayed(_power_one)(1000 * i + s, c, r, rv, F, dates) for i, c in enumerate((0.0, 0.05, 0.1, 0.2)) for s in range(reps)))
    g = T.groupby("c").agg(szansa=("p", lambda p: float((p < 0.05).mean())), zmiana_pct=("zmiana_pct", "mean"), blad_pct=("blad_pct", "mean"), dni=("dni", "first"), monet=("monet_dziennie", "first"), powtorzen=("p", "size")).reset_index()
    print(g.round(3).to_string(index=False))
    os.makedirs(OUT, exist_ok=True)
    json.dump({"monety": P["r"].shape[1], "wyniki": g.to_dict("records")}, open(os.path.join(OUT, "coin_panel_power.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


# --- test główny ----------------------------------------------------------------------------------------------------------------
def _relabel(seed: int, U: pd.DataFrame, r, rv, F, dates, ref) -> float:
    """Placebo: każda moneta dostaje sygnał innej monety; czas i ogólny ruch sygnału zostają."""
    p = np.random.default_rng(seed).permutation(U.shape[1])
    fix = np.flatnonzero(p == np.arange(len(p)))
    p[fix] = np.roll(p[fix], 1)
    return compare(evaluate(r, rv, F, dates, rank(pd.DataFrame(U.to_numpy()[:, p]).where(np.isfinite(r))).to_numpy()), ref, dates)["zmiana_pct"]


def sums() -> dict:
    """Sumy bez znaków CR, żeby zmiana końców linii przez gita nie udawała zmiany treści."""
    return {os.path.basename(f): hashlib.sha256(open(f, "rb").read().replace(b"\r", b"")).hexdigest() for f in (PLAN, os.path.join("src", "risk", "coin_panel.py"), os.path.join("src", "market", "positioning_panel.py"))}


def freeze() -> None:
    if os.path.exists(CONSENT):
        raise SystemExit(f"{CONSENT} już istnieje: zasady są zamrożone.")
    json.dump({"zamrozono": time.strftime("%Y-%m-%d %H:%M"), "sha256": sums()}, open(CONSENT, "w", encoding="utf-8"), indent=1)


def depth_gap(slopes: np.ndarray) -> float:
    """O ile % głębszy jest VaR 5% w górnej piątej części monet (u = 0,4) niż w dolnej (u = -0,4); razem zmienność i ogon."""
    return 100 * float(np.exp(0.5 * 0.8 * slopes[0]) * (1 + 0.4 * slopes[3]) / (1 - 0.4 * slopes[3]) - 1)


def verdict(t: dict, better_than_placebo: float, gap: float, detectable: float) -> str:
    """Reguła z planu (punkt 6). detectable: średnia zmiana straty (%, ujemna) przy wszczepionym c = 0,1."""
    if t["p"] < 0.05 and better_than_placebo >= 0.95:
        if gap <= 0:
            return "odwrotny kierunek: hipoteza niepotwierdzona"
        return "potwierdzona" if gap >= MIN_EFFECT else "potwierdzona, ale efekt bez znaczenia praktycznego"
    return "odrzucona: dane wykluczają efekt, który miałby znaczenie" if t["zmiana_pct"] - 1.645 * t["blad_pct"] > detectable else "nierozstrzygnięte"


def run(jobs: int, placebo: int) -> None:
    if not os.path.exists(CONSENT):
        raise SystemExit(f"Test główny jest zablokowany: brak {CONSENT} (zob. plan, punkt 8).")
    if json.load(open(CONSENT, encoding="utf-8"))["sha256"] != sums():
        raise SystemExit("Plan albo kod zmienił się po zamrożeniu: test główny zablokowany.")
    P = prices()
    S = disagreement(P)
    r, rv, F, dates = P["r"].to_numpy(), P["rv"].to_numpy(), features(P), P["r"].index
    ref = evaluate(r, rv, F, dates, None)
    U = rank(S.where(P["r"].notna()))
    u0 = U.to_numpy()
    a = evaluate(r, rv, F, dates, U.to_numpy())
    main_ = compare(a, ref, dates)
    pl = np.array(Parallel(n_jobs=jobs)(delayed(_relabel)(s, S, r, rv, F, dates, ref) for s in range(placebo)))
    sl = a["slopes"].mean(0)
    hit = lambda m, x: [float(np.nanmean(np.where(np.isfinite(x["L"][:, :, j]) & m, x["rn"] <= x["V"][:, :, j], np.nan))) for j in range(3)]
    u = U.to_numpy()
    gap, detectable = depth_gap(sl), next(x["zmiana_pct"] for x in json.load(open(os.path.join(OUT, "coin_panel_power.json"), encoding="utf-8"))["wyniki"] if x["c"] == 0.1)
    better = float((main_["zmiana_pct"] < pl).mean())
    opis = lambda U2, m=None: {k: v for k, v in compare(evaluate(r, rv, F, dates, U2), ref, dates, m).items() if k != "p"}
    big = (P["qv"].rolling(30, min_periods=20).mean().rank(axis=1, ascending=False) <= 40).to_numpy()
    res = {"werdykt": verdict(main_, better, gap, detectable), "roznica_VaR5_pct": gap, "glowny": main_,
           "opis": {"ze znakiem (duzi minus tłum)": opis(rank(disagreement(P, signed=True).where(P["r"].notna())).to_numpy()), "40 monet o największym obrocie": opis(u0, big), "pozostałe": opis(u0, ~big)}, "lepszy_od_placebo": better, "placebo_mediana": float(np.median(pl)), "nachylenie_zmiennosc": float(sl[0]), "nachylenie_ogon": [float(x) for x in sl[1:]],
           "lata": {str(y): {k: v for k, v in compare(a, ref, dates, np.repeat((dates.year == y)[:, None], r.shape[1], 1)).items() if k != "p"} for y in (2024, 2025, 2026)},
           "przekroczenia_odniesienia": {"górna piąta część": hit(u > 0.3, ref), "dolna piąta część": hit((u < -0.3), ref)}}
    json.dump(res, open(os.path.join(OUT, "coin_panel.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--power", action="store_true")
    ap.add_argument("--run", action="store_true")
    ap.add_argument("--freeze", action="store_true")
    ap.add_argument("--reps", type=int, default=50)
    ap.add_argument("--placebo", type=int, default=200)
    ap.add_argument("--jobs", type=int, default=10)
    a = ap.parse_args()
    t = time.time()
    if a.power:
        power(a.jobs, a.reps)
    if a.freeze:
        freeze()
    if a.run:
        run(a.jobs, a.placebo)
    print(f"{time.time() - t:.0f} s")


if __name__ == "__main__":
    main()
