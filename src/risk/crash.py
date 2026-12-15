"""H8 - prawdopodobieństwo dużego spadku: czy nastroje grup pomagają przewidzieć krach tygodniowy.

Zdarzenie: skumulowany zwrot logarytmiczny w kolejnych 7 dniach < log(0,9) (spadek o ponad 10%).
Druga wersja: spadek dzienny o ponad 5%. Prognozy kroczące jak w src.risk.var_es (uczenie co miesiąc
od 01.2021 na danych od 02.2018, purging okna celu).

Modele:
  - częstość historyczna z ostatnich 500 dni (punkt odniesienia),
  - regresja logistyczna: HAR + rynek; + warstwy (tłum, wieloryby, instytucje, rozrzut); + uwaga,
  - XGBoost na wszystkich zmiennych.
Ocena: Brier, log loss, AUC; porównania testem Diebolda-Mariano na log loss.

Uruchomienie z katalogu głównego repo:
    python -m src.risk.crash
Wynik: data/processed/risk/crash.parquet
"""
import os
import time
import warnings

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from sklearn.linear_model import LogisticRegression

from src.forecast.features import build

warnings.filterwarnings("ignore")
OUT = os.path.join("data", "processed", "risk")
OOS_START = pd.Timestamp("2021-01-01")
EVENTS = {"spadek > 10% w 7 dni": (7, np.log(0.90)), "spadek > 5% w 1 dzień": (1, np.log(0.95))}
CORE = ["tlum", "wieloryby", "instytucje", "div_rozrzut"]


class _Logit:
    def __init__(self, cols):
        self.cols = cols

    def fit(self, X, y):
        Z = X[self.cols].astype(float)
        self.mu, self.sd = Z.mean(), Z.std().replace(0, 1).fillna(1)
        self.m = LogisticRegression(C=0.5, max_iter=5000).fit(((Z - self.mu) / self.sd).fillna(0), y)
        return self

    def predict(self, X):
        return self.m.predict_proba(((X[self.cols].astype(float) - self.mu) / self.sd).fillna(0))[:, 1]


class _XGB:
    def __init__(self, cols):
        self.cols = cols

    def fit(self, X, y):
        import xgboost as xgb
        self.m = xgb.XGBClassifier(n_estimators=300, max_depth=2, learning_rate=0.03, subsample=0.8, colsample_bytree=0.8,
                                   min_child_weight=20, tree_method="hist", random_state=0, n_jobs=4).fit(X[self.cols], y)
        return self

    def predict(self, X):
        return self.m.predict_proba(X[self.cols])[:, 1]


def _specs(groups):
    har, rynek, uwaga = groups["har"], groups["rynek"], groups["uwaga"]
    everything = sum(groups.values(), [])
    return {"Logit: HAR + rynek": lambda: _Logit(har + rynek),
            "Logit: HAR + rynek + warstwy": lambda: _Logit(har + rynek + CORE),
            "Logit: HAR + rynek + warstwy + uwaga": lambda: _Logit(har + rynek + CORE + uwaga),
            "XGBoost: wszystko": lambda: _XGB(everything)}


def _step(X, groups, events, R, Rn):
    out = []
    for name_e, (h, thr) in EVENTS.items():
        y = events[name_e]
        train = (X.index <= R - pd.Timedelta(days=h + 1)) & y.notna().to_numpy()
        seg = (X.index >= R - pd.Timedelta(days=1)) & (X.index <= Rn - pd.Timedelta(days=2)) & y.notna().to_numpy()
        if not seg.any():
            continue
        base = pd.DataFrame({"date": X.index[seg], "zdarzenie": name_e, "y": y[seg].to_numpy()})
        hist = y[train].iloc[-500:].mean()
        out.append(base.assign(model="Częstość historyczna (500 dni)", p=hist))
        for name, make in _specs(groups).items():
            m = make().fit(X[train], y[train].astype(int))
            out.append(base.assign(model=name, p=m.predict(X[seg])))
    return out


def main() -> None:
    t0 = time.time()
    X, groups, _ = build()
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").set_index("date").sort_index()
    r = panel["log_return"].reindex(X.index)
    events = {}
    for name_e, (h, thr) in EVENTS.items():
        fut = r[::-1].rolling(h, min_periods=h).sum()[::-1].shift(-1)
        events[name_e] = (fut < thr).astype(float).where(fut.notna())
    refits = list(pd.date_range(OOS_START, X.index.max(), freq="MS"))
    ends = refits[1:] + [X.index.max() + pd.Timedelta(days=1)]
    parts = Parallel(n_jobs=6)(delayed(_step)(X, groups, events, R, Rn) for R, Rn in zip(refits, ends))
    out = pd.concat([f for p in parts for f in p], ignore_index=True)
    os.makedirs(OUT, exist_ok=True)
    out.to_parquet(os.path.join(OUT, "crash.parquet"))
    print(f"Gotowe: {len(out):,} prognoz, {time.time() - t0:.0f} s; częstość zdarzeń: "
          + ", ".join(f"{k}: {100 * v.loc[OOS_START:].mean():.1f}%" for k, v in events.items()))


if __name__ == "__main__":
    main()
