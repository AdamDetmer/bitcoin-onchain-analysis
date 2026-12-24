"""H8 - prognozy ryzyka poza próbą: jednodniowy VaR i ES zwrotu BTC z modeli z sentymentem i reżimem.

Schemat: prognozy kroczące, okno rozszerzające. Na początku każdego miesiąca od 01.2021 modele są
szacowane na danych od 02.2018 do dnia poprzedzającego i prognozują każdy dzień tego miesiąca
(prognoza na dzień t+1 z informacji do t). Daje to trzy okresy oceny: przed ETF-ami (2021 - 10.01.2024),
po ETF-ach i główny test 2025 - dziś (ten sam co w turnieju modeli, notebook 04).

Modele (VaR i ES na poziomach 1%, 2,5%, 5%; zwroty logarytmiczne w %):
  1. Symulacja historyczna (HS, 500 dni) - punkt odniesienia praktyki.
  2. GARCH-t, MS(2)-GARCH-t, MS(2)-GARCH-t z rozrzutem w przejściach (TVTP) - ze zwrotów dziennych
     (silnik src.regimes.markov); VaR = kwantyl mieszaniny reżimów, ES = średnia VaR z siatki poziomów.
  3. Filtrowana symulacja historyczna z modeli zmienności z turnieju (HAR, HAR + rynek,
     HAR + rynek + warstwy, Elastic Net i XGBoost na wszystkich zmiennych): sigma_{t+1} z prognozy
     wariancji, VaR = sigma * kwantyl standaryzowanych zwrotów z próby uczącej, ES analogicznie
     (Barone-Adesi i in., 1999).
  4. "Ogon zależny od niezgody": jak HAR + rynek + warstwy, ale kwantyl standaryzowanego zwrotu zależy
     liniowo od nastrojów trzech grup i rozrzutu (regresja kwantylowa, Koenker i Bassett, 1978) -
     sentyment może zmieniać nie tylko skalę ryzyka, ale i grubość ogona. Prognoza kwantyla jest
     ograniczona do 0,5-2 x kwantyla bezwarunkowego (przy 1% obserwacji w ogonie jest mało i bez tego
     regresja potrafi dać kwantyl bliski zera).

Do tego ryzyko wielodniowe (--multi): VaR i ES skumulowanego zwrotu w kolejnych 7 i 30 dniach z tych
samych modeli zmienności (cele y7, y30 z turnieju) i symulacji historycznej.

Uruchomienie z katalogu głównego repo:
    python -m src.risk.var_es [--jobs 6] [--skip-garch]
    python -m src.risk.var_es --multi
Wynik: data/processed/risk/var_es.parquet (wiersz = dzień prognozowany x model),
       data/processed/risk/var_es_multi.parquet (wiersz = dzień prognozy x model x horyzont)
"""
import argparse
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed

from src.forecast.features import build
from src.forecast.models import ENet, OLS, XGB

warnings.filterwarnings("ignore")

OUT = os.path.join("data", "processed", "risk")
OOS_START = pd.Timestamp("2021-01-01")
LEVELS = (0.01, 0.025, 0.05)
HS_WINDOW = 500
CORE = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]
XGB_FIXED = dict(max_depth=3, learning_rate=0.03, min_child_weight=20, n_estimators=300)   # bez strojenia na teście
ES_GRID = 20


TAIL_MODELS = {"HAR + rynek + warstwy": "HAR + rynek + warstwy, ogon zależny od niezgody",
               "HAR + rynek + warstwy + Baa": "HAR + rynek + warstwy + Baa, ogon zależny od niezgody"}


def _vol_specs(groups):
    har, rynek = groups["har"], groups["rynek"]
    everything = sum(groups.values(), [])
    return {"HAR": lambda: OLS(har), "HAR + rynek": lambda: OLS(har + rynek),
            "HAR + rynek + warstwy": lambda: OLS(har + rynek + CORE),
            "HAR + rynek + warstwy + Baa": lambda: OLS(har + rynek + CORE + groups["makro"]),
            "Elastic Net: wszystko": lambda: ENet(everything),
            "XGBoost: wszystko": lambda: XGB(everything, params=XGB_FIXED)}


def _rows(dates, model, r, sigma, var, es):
    d = pd.DataFrame({"date": dates, "model": model, "r": r, "sigma": sigma})
    for lv in LEVELS:
        d[f"VaR{lv:g}"], d[f"ES{lv:g}"] = var[lv], es[lv]
    return d


def _tail_quantiles(Ftr, ztr, Fse, ratio) -> tuple[dict, dict]:
    """Kwantyle standaryzowanego zwrotu zależne od niezgody: osobna regresja kwantylowa dla każdego poziomu,
    stabilizacja do 0,5x - 2x kwantyla bezwarunkowego, potem uporządkowanie (rearrangement; Chernozhukov,
    Fernandez-Val i Galichon, 2010): osobne regresje mogą się przeciąć (VaR 1% łagodniejszy niż 5%),
    więc w każdym dniu sortujemy prognozy kwantyli rosnąco po poziomach. ES = kwantyl x stosunek ES/VaR
    z próby uczącej, również uporządkowane."""
    from sklearn.linear_model import QuantileRegressor
    Q = []
    for lv in LEVELS:
        qr = QuantileRegressor(quantile=lv, alpha=0.0, solver="highs").fit(Ftr, ztr)
        q0 = np.quantile(ztr, lv)                                  # kwantyl bezwarunkowy (< 0)
        Q.append(np.clip(qr.predict(Fse), 2 * q0, 0.5 * q0))
    Q = np.sort(np.column_stack(Q), axis=1)                        # LEVELS rosnąco -> kwantyle rosnąco
    E = np.sort(Q * np.array([ratio[lv] for lv in LEVELS]), axis=1)
    return ({lv: Q[:, i] for i, lv in enumerate(LEVELS)}, {lv: E[:, i] for i, lv in enumerate(LEVELS)})


def _vol_step(X, groups, y1, rn, R, Rn):
    """Modele zmienności na jeden miesiąc: uczenie na dniach t <= R-2 (cel t+1 <= R-1), prognozy na t+1 w [R, Rn)."""
    idx = X.index
    train = idx <= R - pd.Timedelta(days=2)
    seg = (idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2))
    fdates = idx[seg] + pd.Timedelta(days=1)
    out = []
    for name, make in _vol_specs(groups).items():
        ok = train & y1.notna().to_numpy()
        m = make().fit(X[ok], y1[ok].to_numpy())
        s_tr = np.sqrt(m.predict_var(X[train]))
        z = (rn[train] / s_tr)
        z = z[np.isfinite(z)]
        sig = np.sqrt(m.predict_var(X[seg]))
        var, es, ratio = {}, {}, {}
        for lv in LEVELS:
            q = np.quantile(z, lv)
            e = z[z <= q].mean()
            var[lv], es[lv], ratio[lv] = sig * q, sig * e, e / q
        out.append(_rows(fdates, name, rn[seg].to_numpy(), sig, var, es))
        if name in TAIL_MODELS:                                  # ogon zależny od niezgody
            F = X[CORE]
            mu, sd = F[train].mean(), F[train].std()
            Ftr = ((F[train] - mu) / sd).fillna(0).to_numpy()
            Fse = ((F[seg] - mu) / sd).fillna(0).to_numpy()
            keep = np.isfinite((rn[train] / s_tr).to_numpy())
            ztr = (rn[train] / s_tr).to_numpy()[keep]
            Q, E = _tail_quantiles(Ftr[keep], ztr, Fse, ratio)
            var2 = {lv: sig * Q[lv] for lv in LEVELS}
            es2 = {lv: sig * E[lv] for lv in LEVELS}
            out.append(_rows(fdates, TAIL_MODELS[name], rn[seg].to_numpy(), sig, var2, es2))
    return out


def historical_simulation(r: pd.Series, start: pd.Timestamp) -> pd.DataFrame:
    rows = []
    vals = r.to_numpy()
    for i, d in enumerate(r.index):
        if d < start or i < HS_WINDOW:
            continue
        w = vals[i - HS_WINDOW:i]
        w = w[np.isfinite(w)]
        row = {"date": d, "model": "Symulacja historyczna (500 dni)", "r": vals[i], "sigma": w.std()}
        for lv in LEVELS:
            q = np.quantile(w, lv)
            row[f"VaR{lv:g}"], row[f"ES{lv:g}"] = q, w[w <= q].mean()
        rows.append(row)
    return pd.DataFrame(rows)


GARCH_SPECS = {"GARCH-t": (1, []), "MS(2)-GARCH-t": (2, []), "MS(2)-GARCH-t + rozrzut (TVTP)": (2, ["div_rozrzut"])}


def _garch_step(r, z, R, Rn):
    from src.regimes.markov import MarkovSwitching, forecast
    tr = r.index < R
    m = r[tr].mean()
    grid = sorted({lv * (i - 0.5) / ES_GRID for lv in LEVELS for i in range(1, ES_GRID + 1)} | set(LEVELS))
    out = []
    for name, (k, zc) in GARCH_SPECS.items():
        spec = MarkovSwitching(k, "garch", "t", mean=False, n_z=len(zc))
        res = spec.fit(r[tr] - m, z.loc[tr, zc] if zc else None, n_starts=3, hessian=False)
        upto = r.index < Rn
        f = forecast(spec, res, r[upto] - m, z.loc[upto, zc] if zc else None, levels=tuple(grid))
        f = f[f.index >= R]
        var = {lv: f[f"VaR{lv:g}"].to_numpy() + m for lv in LEVELS}
        es = {lv: np.mean([f[f"VaR{lv * (i - 0.5) / ES_GRID:g}"].to_numpy() for i in range(1, ES_GRID + 1)], axis=0) + m
              for lv in LEVELS}
        out.append(_rows(f.index, name, r[f.index].to_numpy(), np.sqrt(f["var"].to_numpy()), var, es))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--skip-garch", action="store_true")
    ap.add_argument("--multi", action="store_true", help="tylko VaR/ES wielodniowe (7 i 30 dni)")
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    if a.multi:
        main_multi(a.jobs)
        return
    t0 = time.time()
    X, groups, T = build()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    r = (100 * panel["log_return"]).loc[X.index.min():]
    rn = r.shift(-1).reindex(X.index)
    refits = list(pd.date_range(OOS_START, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]

    parts = Parallel(n_jobs=a.jobs)(delayed(_vol_step)(X, groups, T["y1"], rn, R, Rn) for R, Rn in zip(refits, ends))
    frames = [f for p in parts for f in p]
    print(f"  modele zmienności: {len(refits)} miesięcy, {time.time() - t0:.0f} s")
    frames.append(historical_simulation(r, OOS_START))
    path = os.path.join(OUT, "var_es.parquet")
    if not a.skip_garch:
        from src.divergence.index import build_index
        z = build_index(panel.reset_index()).set_index("date")[["div_rozrzut"]].reindex(r.index).ffill()
        g = Parallel(n_jobs=max(a.jobs * 2, 1))(delayed(_garch_step)(r, z, R, Rn) for R, Rn in zip(refits, ends))
        frames += [f for p in g for f in p]
        print(f"  GARCH: {len(refits)} miesięcy, {time.time() - t0:.0f} s")
    elif os.path.exists(path):
        old = pd.read_parquet(path)
        frames.append(old[old["model"].isin(GARCH_SPECS)])
    out = pd.concat(frames, ignore_index=True)
    out = out[out["date"] <= X.index.max()].dropna(subset=["r"])
    out.to_parquet(path)
    print(f"Gotowe: {len(out):,} prognoz, {out['model'].nunique()} modeli, {time.time() - t0:.0f} s -> {path}")



# --- ryzyko wielodniowe: VaR i ES skumulowanego zwrotu w kolejnych h dniach --------------------

MULTI_H = (7, 30)


def _multi_step(X, groups, T, r, R, Rn):
    """Zwrot skumulowany R_t(h) = r_{t+1} + ... + r_{t+h}; sigma_h = pierwiastek z h x prognozy średniej
    wariancji dziennej w tym oknie (modele z turnieju dla celu y_h). Kwantyle standaryzowanego zwrotu
    z próby uczącej (okna nakładające się). Uczenie: okno celu kończy się przed R (purging)."""
    idx = X.index
    out = []
    for h in MULTI_H:
        Rh = r[::-1].rolling(h, min_periods=h).sum()[::-1].shift(-1).reindex(idx)      # suma r_{t+1..t+h}
        y = T[f"y{h}"]
        train = idx <= R - pd.Timedelta(days=h + 1)
        seg = (idx >= R - pd.Timedelta(days=1)) & (idx <= Rn - pd.Timedelta(days=2))
        for name, make in _vol_specs(groups).items():
            ok = train & y.notna().to_numpy()
            m = make().fit(X[ok], y[ok].to_numpy())
            s_tr = np.sqrt(h * m.predict_var(X[train]))
            z = (Rh[train] / s_tr)
            keep = np.isfinite(z.to_numpy())
            zv = z.to_numpy()[keep]
            sig = np.sqrt(h * m.predict_var(X[seg]))
            var, es, ratio = {}, {}, {}
            for lv in LEVELS:
                q = np.quantile(zv, lv)
                e = zv[zv <= q].mean()
                var[lv], es[lv], ratio[lv] = sig * q, sig * e, e / q
            d = _rows(idx[seg], name, Rh[seg].to_numpy(), sig, var, es)
            d["h"] = h
            out.append(d)
            if name in TAIL_MODELS:
                F = X[CORE]
                mu, sd = F[train].mean(), F[train].std()
                Ftr = ((F[train] - mu) / sd).fillna(0).to_numpy()[keep]
                Fse = ((F[seg] - mu) / sd).fillna(0).to_numpy()
                Q, E = _tail_quantiles(Ftr, zv, Fse, ratio)
                var2 = {lv: sig * Q[lv] for lv in LEVELS}
                es2 = {lv: sig * E[lv] for lv in LEVELS}
                d = _rows(idx[seg], TAIL_MODELS[name], Rh[seg].to_numpy(), sig, var2, es2)
                d["h"] = h
                out.append(d)
        # symulacja historyczna: kwantyle h-dniowych zwrotów z ostatnich 500 dni (tylko okna już zakończone)
        rows = []
        for t in idx[seg]:
            past = Rh[(Rh.index <= t - pd.Timedelta(days=h)) & (Rh.index > t - pd.Timedelta(days=h + HS_WINDOW))].dropna().to_numpy()
            row = {"date": t, "model": "Symulacja historyczna (500 dni)", "r": Rh.get(t, np.nan), "sigma": past.std(), "h": h}
            for lv in LEVELS:
                q = np.quantile(past, lv)
                row[f"VaR{lv:g}"], row[f"ES{lv:g}"] = q, past[past <= q].mean()
            rows.append(row)
        out.append(pd.DataFrame(rows))
    return out


def main_multi(jobs: int = 6) -> None:
    """Uruchomienie: python -c "from src.risk.var_es import main_multi; main_multi()" albo --multi."""
    t0 = time.time()
    X, groups, T = build()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    r = (100 * panel["log_return"]).loc[X.index.min():]
    refits = list(pd.date_range(OOS_START, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]
    parts = Parallel(n_jobs=jobs)(delayed(_multi_step)(X, groups, T, r, R, Rn) for R, Rn in zip(refits, ends))
    out = pd.concat([f for p in parts for f in p], ignore_index=True).dropna(subset=["r"])
    out.to_parquet(os.path.join(OUT, "var_es_multi.parquet"))
    print(f"Wielodniowe: {len(out):,} prognoz, {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
