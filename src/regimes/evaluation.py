"""Testy jakości prognoz: gęstość (log score), VaR, wariancja. Używane w ocenie poza próbą (H5, H8).

- Diebold i Mariano (1995): porównanie dwóch prognoz przez średnią różnicę strat, błąd HAC (Newey-West).
- Kupiec (1995): czy odsetek przekroczeń VaR = poziom (pokrycie bezwarunkowe).
- Christoffersen (1998): niezależność przekroczeń (łańcuch Markowa) i pokrycie warunkowe.
- Engle i Manganelli (2004), test DQ: przekroczenia nieprzewidywalne z przeszłych przekroczeń i samego VaR.
- Strata kwantylowa (tick loss) - do porównania VaR dwóch modeli testem DM (González-Rivera i in., 2004).
- QLIKE (Patton, 2011): strata prognozy wariancji odporna na szum w zmienności zrealizowanej.
"""
import numpy as np
import pandas as pd
import statsmodels.api as sm
from scipy import stats


def diebold_mariano(loss_a: pd.Series, loss_b: pd.Series, lags: int | None = None) -> dict:
    """Średnia d = strata_a - strata_b; d < 0 -> model a lepszy. Statystyka z błędem HAC."""
    d = (loss_a - loss_b).dropna()
    lags = lags if lags is not None else int(np.floor(4 * (len(d) / 100) ** (2 / 9)))
    r = sm.OLS(d.to_numpy(), np.ones(len(d))).fit(cov_type="HAC", cov_kwds={"maxlags": lags})
    return {"mean_diff": float(r.params[0]), "DM": float(r.tvalues[0]), "p": float(r.pvalues[0]), "n": len(d)}


def kupiec(hits: np.ndarray, level: float) -> float:
    n, x = len(hits), int(hits.sum())
    ph = x / n
    ll0 = (n - x) * np.log(1 - level) + x * np.log(level)
    ll1 = (n - x) * np.log(1 - ph) if x < n else 0.0
    ll1 += x * np.log(ph) if x > 0 else 0.0
    return float(stats.chi2.sf(-2 * (ll0 - ll1), 1))


def christoffersen(hits: np.ndarray, level: float) -> tuple[float, float]:
    """p-wartości: niezależność i pokrycie warunkowe (UC + IND, 2 stopnie swobody)."""
    h = hits.astype(int)
    a, b = h[:-1], h[1:]
    n00, n01 = np.sum((a == 0) & (b == 0)), np.sum((a == 0) & (b == 1))
    n10, n11 = np.sum((a == 1) & (b == 0)), np.sum((a == 1) & (b == 1))
    p01 = n01 / max(n00 + n01, 1)
    p11 = n11 / max(n10 + n11, 1)
    p = (n01 + n11) / max(n00 + n01 + n10 + n11, 1)

    def ll(k, n, q):
        return (n * np.log(1 - q) if n and q < 1 else 0.0) + (k * np.log(q) if k and q > 0 else 0.0)

    lr_ind = -2 * (ll(n01 + n11, n00 + n10, p) - ll(n01, n00, p01) - ll(n11, n10, p11))
    p_uc = kupiec(hits, level)
    lr_uc = stats.chi2.isf(p_uc, 1) if p_uc > 0 else np.inf
    return float(stats.chi2.sf(lr_ind, 1)), float(stats.chi2.sf(lr_uc + lr_ind, 2))


def dq_test(ret: np.ndarray, var: np.ndarray, level: float, lags: int = 4) -> float:
    """Test DQ: regresja (hit - level) na stałej, `lags` opóźnionych hitach i VaR; chi2(lags + 2)."""
    hit = (ret < var).astype(float) - level
    X = np.column_stack([np.ones(len(hit))] + [np.roll(hit, i) for i in range(1, lags + 1)] + [var])[lags:]
    y = hit[lags:]
    beta, *_ = np.linalg.lstsq(X, y, rcond=None)
    dq = beta @ X.T @ X @ beta / (level * (1 - level))
    return float(stats.chi2.sf(dq, X.shape[1]))


def tick_loss(ret: pd.Series, var: pd.Series, level: float) -> pd.Series:
    return (level - (ret < var).astype(float)) * (ret - var)


def qlike(rv2: pd.Series, h: pd.Series) -> pd.Series:
    return rv2 / h - np.log(rv2 / h) - 1


def var_table(ret: pd.Series, var: pd.Series, level: float) -> dict:
    d = pd.concat([ret, var], axis=1).dropna()
    r, v = d.iloc[:, 0].to_numpy(), d.iloc[:, 1].to_numpy()
    hits = r < v
    p_ind, p_cc = christoffersen(hits, level)
    return {"przekroczenia (%)": 100 * hits.mean(), "p Kupiec": kupiec(hits, level), "p niezależność": p_ind,
            "p Christoffersen (CC)": p_cc, "p DQ": dq_test(r, v, level), "n": len(r)}
