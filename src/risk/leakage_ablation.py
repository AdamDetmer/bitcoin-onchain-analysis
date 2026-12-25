"""Skąd biorą się bardzo wysokie wyniki modeli godzinowych? Kontrolowany eksperyment na własnych danych (pomysł 43 z drugiej listy).

W repozytorium jest benchmark drugiego zespołu (cross_model_benchmark_report.md): XGBoost ma tam Sharpe 18,84, 96,67% trafień i 30 transakcji, a nasza
ekonometria dzienna nie znajduje przewidywalności kierunku. Tu nie uruchamiamy ani nie zmieniamy ich kodu (src/hourly). Budujemy prosty model na
własnych danych i powtarzamy zasady oceny, które widać w ich kodzie, a potem poprawiamy je po jednej:
  0. jak w benchmarku: cel "cena dotknie +1,5% w ciągu 24 h"; miary dzienne łączone po dacie (godzina 03:00 widzi wartość z całego dnia); próg wybrany
     na zbiorze testowym (największa precyzja, min. 30 sygnałów); pozycje nakładają się; brak zlecenia obronnego (strata = zamknięcie po 24 h);
     Sharpe z transakcji razy pierwiastek z ich liczby w roku;
  1. miary dzienne opóźnione o dzień;                 2. próg wybrany na zbiorze walidacyjnym;
  3. jedna pozycja naraz;                             4. symetryczne zlecenie obronne -1,5% i cel "co będzie pierwsze: +1,5% czy -1,5%"
     (oba w tej samej godzinie = strata);             5. Sharpe z dziennych zwrotów kapitału (z dniami bez pozycji).
Koszt 0,05% na stronę, jak w benchmarku. Okna: pięć kolejnych okresów testowych po 4180 godzin (jak u nich), przed każdym 4180 godzin walidacji,
uczenie na wszystkim wcześniej od 2019 r., 24 godziny przerwy na granicach. Model: HistGradientBoosting o stałych ustawieniach.

USTALONE PRZED URUCHOMIENIEM (24.12.2026):
  - główny: wersja 4, pięć okien razem, średni zwrot z transakcji po kosztach > 0, test t jednostronny, p < 0,05 = zostaje zyskowny sygnał;
  - pomocniczo: AUC celu "co będzie pierwsze" (przedział z losowania dni); AUC tego samego wyniku dla dotknięcia +1,5% i dla dotknięcia -1,5%
    (jeśli podobne, model przewiduje zmienność, a nie kierunek); AUC samej zmienności z ostatnich 24 h; ile daje sam wybór progu na teście, gdy wynik
    modelu przesuniemy losowo w czasie (500 przesunięć: sygnał bez wartości, ta sama ciągłość).

DODANE PO PIERWSZYM URUCHOMIENIU (test główny bez zmian):
  - Sharpe nie jest liczony, gdy wszystkie transakcje kończą się tym samym zyskiem (odchylenie zero dawało miliony);
  - AUC samego kierunku: tylko godziny, w których któraś bariera padła. Cel "co będzie pierwsze" ma zero także wtedy, gdy nie padła żadna, więc jego
    AUC rośnie od samej prognozy zmienności.

    python -m src.risk.leakage_ablation          # CPU, ok. 1-2 min
Wynik: data/processed/risk/leakage_ablation.json
"""
from __future__ import annotations

import json
import os
import time

import numpy as np
import pandas as pd
from scipy import stats
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score

OUT = os.path.join("data", "processed", "risk", "leakage_ablation.json")
H, B, FEE, W, WINDOWS, MIN_N = 24, 0.015, 0.0005, 4180, 5, 30
TAUS = np.arange(0.50, 0.90, 0.02)
DAILY = ["rv", "range_vol", "log_return", "active_addresses", "ex_netflow_btc", "cdd", "tx_count", "dvol_close", "spent_btc", "total_volume"]


def data() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    k = pd.read_parquet("data/raw/market/btc_5m.parquet", columns=["ts", "open", "high", "low", "close", "volume_usdt"]).set_index("ts").loc["2018-10-01":]
    h = k.resample("1h").agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume_usdt": "sum"}).dropna()
    c, r, X = h["close"], np.log(h["close"]).diff(), pd.DataFrame(index=h.index)
    for n in (1, 3, 6, 12, 24, 72, 168):
        X[f"ret_{n}"] = np.log(c / c.shift(n))
    for n in (6, 24, 72, 168):
        X[f"vol_{n}"] = r.rolling(n).std()
    X["range_24"] = np.log(h["high"].rolling(24).max() / h["low"].rolling(24).min())
    X["od_max_24"], X["od_min_24"] = np.log(c / h["high"].rolling(24).max()), np.log(c / h["low"].rolling(24).min())
    lv = np.log(h["volume_usdt"].clip(lower=1))
    X["wolumen"] = lv - lv.rolling(168).mean()
    X["godz_sin"], X["godz_cos"], X["dzien"] = np.sin(2 * np.pi * X.index.hour / 24), np.cos(2 * np.pi * X.index.hour / 24), X.index.dayofweek
    p = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date")[DAILY]
    p["active_addresses"] = np.log(p["active_addresses"]).diff()
    day = X.index.normalize()
    leak, ok = (X.join(pd.DataFrame(q.reindex(day).to_numpy(), X.index, [f"d_{x}" for x in DAILY])) for q in (p, p.shift(1)))
    hi = np.stack([h["high"].shift(-i) for i in range(1, H + 1)], 1) / c.to_numpy()[:, None] - 1
    lo = np.stack([h["low"].shift(-i) for i in range(1, H + 1)], 1) / c.to_numpy()[:, None] - 1
    up, dn = hi >= B, lo <= -B
    iu, idn = np.where(up.any(1), up.argmax(1), H), np.where(dn.any(1), dn.argmax(1), H)
    end = (c.shift(-H) / c - 1).to_numpy()
    Y = pd.DataFrame({"up": up.any(1), "down": dn.any(1), "first": iu < idn, "end": end, "t_up": iu + 1, "t_sl": np.minimum(np.minimum(iu, idn) + 1, H),
                      "ret_bez": np.where(up.any(1), B, end), "ret_sl": np.where(iu < idn, B, np.where(idn < H, -B, end)), "close": c.to_numpy()}, X.index)
    Y["t_up"] = Y["t_up"].clip(upper=H)
    ok_rows = Y["end"].notna() & X["vol_168"].notna() & (X.index >= "2019-01-01")
    return leak[ok_rows], ok[ok_rows], Y[ok_rows]


def threshold(p: np.ndarray, y: np.ndarray) -> float:
    best, tau = -1.0, np.inf
    for t in TAUS:
        m = p >= t
        if m.sum() >= MIN_N and y[m].mean() > best:
            best, tau = y[m].mean(), t
    return tau


def trades(sig: np.ndarray, dur: np.ndarray) -> np.ndarray:
    """Jedna pozycja naraz: kolejny sygnał liczy się dopiero po zamknięciu poprzedniej."""
    out, free = [], 0
    for i in np.flatnonzero(sig):
        if i >= free:
            out.append(i)
            free = i + int(dur[i])
    return np.array(out, dtype=int)


def stat(ret: np.ndarray, n_hours: int) -> dict:
    if len(ret) < 2:
        return {"n": len(ret), "trafienia": np.nan, "zwrot_pct": 100 * float(np.prod(1 + ret) - 1), "sharpe": np.nan}
    return {"n": len(ret), "trafienia": float((ret > 0).mean()), "zwrot_pct": 100 * float(np.prod(1 + ret) - 1), "sharpe": float(ret.mean() / ret.std() * np.sqrt(8760 * len(ret) / n_hours)) if ret.std() > 1e-6 else np.nan}


def main() -> None:
    t0 = time.time()
    leak, ok, Y = data()
    n, rng = len(Y), np.random.default_rng(0)
    make = lambda: HistGradientBoostingClassifier(learning_rate=0.03, max_iter=250, max_depth=4, min_samples_leaf=200, l2_regularization=10, random_state=0)
    print(f"{n} godzin, {Y.index.min():%Y-%m-%d} - {Y.index.max():%Y-%m-%d}; dotknięcie +1,5%: {Y['up'].mean():.3f}, -1,5%: {Y['down'].mean():.3f}, najpierw +1,5%: {Y['first'].mean():.3f}", flush=True)
    rows, auc, final, rand, oos = [], [], [], [], []
    for w in range(WINDOWS):
        e = n - (WINDOWS - 1 - w) * W
        te, va, tr = np.arange(e - W, e), np.arange(e - 2 * W, e - W - H), np.arange(0, e - 2 * W - H)
        y, first, rb, rs = (Y[c].to_numpy() for c in ("up", "first", "ret_bez", "ret_sl"))
        fit = lambda X, t: (lambda m: (m.predict_proba(X.iloc[va])[:, 1], m.predict_proba(X.iloc[te])[:, 1]))(make().fit(X.iloc[tr], t[tr]))
        (_, p0), (v1, p1), (v4, p4) = fit(leak, y), fit(ok, y), fit(ok, first)
        okno = f"{Y.index[te[0]]:%m.%Y}-{Y.index[te[-1]]:%m.%Y}"
        s0, s1, s2 = (te[p >= t] for p, t in ((p0, threshold(p0, y[te])), (p1, threshold(p1, y[te])), (p1, threshold(v1, y[va]))))
        s3 = te[trades(p1 >= threshold(v1, y[va]), Y["t_up"].to_numpy()[te])]
        s4 = te[trades(p4 >= threshold(v4, first[va]), Y["t_sl"].to_numpy()[te])]
        for i, (s, r, q, t) in enumerate(((s0, rb, p0, y), (s1, rb, p1, y), (s2, rb, p1, y), (s3, rb, p1, y), (s4, rs, p4, first))):
            rows.append({"wersja": i, "okno": okno, "auc": float(roc_auc_score(t[te], q)), **stat(r[s] - 2 * FEE, W)})
        final.append(rs[s4] - 2 * FEE)
        d = pd.Series(rs[s4] - 2 * FEE, Y.index[s4] + pd.to_timedelta(Y["t_sl"].to_numpy()[s4], unit="h")).resample("1D").sum().reindex(pd.date_range(Y.index[te[0]].normalize(), Y.index[te[-1]].normalize()), fill_value=0.0)
        rows.append({**rows[-1], "wersja": 5, "sharpe": float(d.mean() / d.std() * np.sqrt(365)) if d.std() > 0 else np.nan})
        auc.append({"okno": okno, "wynik -> dotknie +1,5%": rows[-5]["auc"], "ten sam wynik -> dotknie -1,5%": float(roc_auc_score(Y["down"].to_numpy()[te], p1)), "ten sam wynik -> co pierwsze": float(roc_auc_score(first[te], p1)),
                    "sama zmienność 24 h -> dotknie +1,5%": float(roc_auc_score(y[te], ok["vol_24"].to_numpy()[te])), "model uczony na 'co pierwsze'": rows[-1]["auc"]})
        for s in rng.integers(48, W - 48, 100):
            q = np.roll(p1, s)
            rand.append({"okno": okno, **stat(rb[te][q >= threshold(q, y[te])] - 2 * FEE, W)})
        oos.append(pd.DataFrame({"p": p4, "y": first[te], "okno": w, "d": Y.index[te].normalize(), "padla": (Y["up"] | Y["down"]).to_numpy()[te]}))
    R, A, Q, f, O = pd.DataFrame(rows), pd.DataFrame(auc), pd.DataFrame(rand), np.concatenate(final), pd.concat(oos)
    mean_auc = lambda o: float(np.mean([roc_auc_score(g["y"], g["p"]) for _, g in o.groupby("okno")]))
    def ci(o: pd.DataFrame) -> dict:
        parts, bs = [g for _, g in o.groupby("d")], []
        for _ in range(300):
            bs.append(mean_auc(pd.concat([parts[i] for i in rng.integers(0, len(parts), len(parts))])))
        return {"srednia": mean_auc(o), "ci": [float(q) for q in np.quantile(bs, [.025, .975])], "okna": [float(roc_auc_score(g["y"], g["p"])) for _, g in o.groupby("okno")]}
    t = stats.ttest_1samp(f, 0, alternative="greater")
    res = {"test_glowny": {"n": len(f), "sredni_zwrot_pct": 100 * float(f.mean()), "t": float(t.statistic), "p_jednostronne": float(t.pvalue)},
           "auc_co_pierwsze": ci(O), "auc_kierunek": ci(O[O["padla"]]), "wersje": R.to_dict("records"), "auc": A.to_dict("records"),
           "losowe": {"n": len(Q), "sharpe_mediana": float(Q["sharpe"].median()), "sharpe_q95": float(Q["sharpe"].quantile(.95)), "trafienia_mediana": float(Q["trafienia"].median()), "trafienia_q95": float(Q["trafienia"].quantile(.95)), "udzial_sharpe_ponad_2": float(((Q["sharpe"] > 2) | (Q["trafienia"] == 1)).mean()), "udzial_co_najmniej_18_84": float(((Q["sharpe"] >= 18.84) | (Q["trafienia"] == 1)).mean()), "udzial_same_wygrane": float((Q["trafienia"] == 1).mean())}}
    json.dump(res, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    pd.set_option("display.width", 230)
    print(R.groupby("wersja")[["auc", "n", "trafienia", "zwrot_pct", "sharpe"]].agg({"auc": "mean", "n": "mean", "trafienia": "mean", "zwrot_pct": ["mean", "min", "max"], "sharpe": ["median", "min", "max"]}).round(3).to_string())
    print(R.pivot(index="wersja", columns="okno", values="sharpe").round(2).to_string()); print(A.round(3).to_string()); print({k: v for k, v in res.items() if k in ("test_glowny", "auc_co_pierwsze", "auc_kierunek", "losowe")}, f"{time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
