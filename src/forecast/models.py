"""Modele prognozujące log wariancji (wspólny interfejs: fit(X, y[, X_val, y_val]) -> predict(X)).

Wszystkie modele prognozują y = log średniej wariancji. Do strat na wariancji (QLIKE) prognozę
przeliczamy jako exp(ŷ) * c, gdzie c = średnia exp(reszt) z próby uczącej (smearing, Duan, 1983) -
bez tego exp(E[log v]) systematycznie zaniża E[v].
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.linear_model import ElasticNetCV, LinearRegression, LogisticRegression
from sklearn.model_selection import TimeSeriesSplit


class Base:
    cols: list[str]
    smear: float = 1.0

    def _set_smear(self, X, y):
        self.smear = float(np.nanmean(np.exp(y - self.predict(X))))     # braki (luki RV) pomijamy

    def predict_var(self, X) -> np.ndarray:
        return np.exp(self.predict(X)) * self.smear


class Naive(Base):
    """Prognoza = bieżąca wariancja w horyzoncie najbliższym celowi (dzień / tydzień / miesiąc)."""
    def __init__(self, col: str):
        self.cols = [col]

    def fit(self, X, y, *_):
        self._set_smear(X, y)
        return self

    def predict(self, X):
        return X[self.cols[0]].to_numpy()


class _Scaled(Base):
    """Standaryzacja statystykami z próby uczącej; braki -> 0 (= średnia z próby uczącej)."""
    def _prep(self, X, fit=False):
        Z = X[self.cols].astype(float)
        if fit:
            self.mu, self.sd = Z.mean(), Z.std().replace(0, 1).fillna(1)
        return ((Z - self.mu) / self.sd).fillna(0).to_numpy()


class OLS(_Scaled):
    def __init__(self, cols):
        self.cols = list(cols)

    def fit(self, X, y, *_):
        self.m = LinearRegression().fit(self._prep(X, True), y)
        self._set_smear(X, y)
        return self

    def predict(self, X):
        return self.m.predict(self._prep(X))

    @property
    def coef(self) -> pd.Series:
        return pd.Series(self.m.coef_, index=self.cols)


class ENet(_Scaled):
    """Elastic Net z doborem kary walidacją krzyżową w czasie (5 kolejnych bloków)."""
    def __init__(self, cols):
        self.cols = list(cols)

    def fit(self, X, y, *_):
        self.m = ElasticNetCV(l1_ratio=[0.1, 0.5, 0.9, 1.0], cv=TimeSeriesSplit(5), alphas=50,
                              max_iter=20000, random_state=0).fit(self._prep(X, True), y)
        self._set_smear(X, y)
        return self

    def predict(self, X):
        return self.m.predict(self._prep(X))

    @property
    def coef(self) -> pd.Series:
        return pd.Series(self.m.coef_, index=self.cols)


XGB_GRID = [dict(max_depth=d, learning_rate=lr, min_child_weight=mcw)
            for d in (2, 3, 4) for lr in (0.03, 0.1) for mcw in (5, 20)]


class XGB(Base):
    """Gradient boosting (XGBoost). Braki obsługuje sam. Hiperparametry: siatka XGB_GRID oceniana na
    zbiorze walidacyjnym (ostatni rok próby uczącej) z wczesnym zatrzymaniem; potem model jest uczony
    na całej próbie z wybraną liczbą drzew. Można podać gotowe `params` (bez strojenia)."""
    def __init__(self, cols, params: dict | None = None, seed: int = 0):
        self.cols, self.params, self.seed = list(cols), params, seed

    def _model(self, **kw):
        import xgboost as xgb
        base = dict(n_estimators=2000, subsample=0.8, colsample_bytree=0.8, reg_lambda=1.0,
                    tree_method="hist", random_state=self.seed, n_jobs=8)
        base.update(kw)
        return xgb.XGBRegressor(**base)

    def fit(self, X, y, X_val=None, y_val=None):
        if self.params is None:
            if X_val is None:
                raise ValueError("XGB bez params wymaga zbioru walidacyjnego")
            best = None
            for g in XGB_GRID:
                m = self._model(**g, early_stopping_rounds=100).fit(
                    X[self.cols], y, eval_set=[(X_val[self.cols], y_val)], verbose=False)
                score = m.best_score
                if best is None or score < best[0]:
                    best = (score, {**g, "n_estimators": m.best_iteration + 1})
            self.params = best[1]
            X, y = pd.concat([X, X_val]), np.concatenate([y, y_val])
        self.m = self._model(**self.params).fit(X[self.cols], y, verbose=False)
        self._set_smear(X, y)
        return self

    def predict(self, X):
        return self.m.predict(X[self.cols])

    def contributions(self, X) -> pd.DataFrame:
        """Wkłady SHAP (TreeSHAP wbudowany w XGBoost) dla każdej zmiennej; ostatnia kolumna = stała."""
        import xgboost as xgb
        c = self.m.get_booster().predict(xgb.DMatrix(X[self.cols]), pred_contribs=True)
        return pd.DataFrame(c[:, :-1], index=X.index, columns=self.cols)


class Logit(_Scaled):
    """Klasyfikacja kierunku (cel kontrolny)."""
    def __init__(self, cols):
        self.cols = list(cols)

    def fit(self, X, y, *_):
        self.m = LogisticRegression(C=0.1, max_iter=5000).fit(self._prep(X, True), y)
        return self

    def predict_proba(self, X):
        return self.m.predict_proba(self._prep(X))[:, 1]


class XGBClass(Base):
    def __init__(self, cols):
        self.cols = list(cols)

    def fit(self, X, y, *_):
        import xgboost as xgb
        self.m = xgb.XGBClassifier(n_estimators=300, max_depth=2, learning_rate=0.03, subsample=0.8,
                                   colsample_bytree=0.8, min_child_weight=20, tree_method="hist",
                                   random_state=0, n_jobs=8).fit(X[self.cols], y)
        return self

    def predict_proba(self, X):
        return self.m.predict_proba(X[self.cols])[:, 1]
