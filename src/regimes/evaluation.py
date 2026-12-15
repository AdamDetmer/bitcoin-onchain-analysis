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
from statsmodels.regression.linear_model import OLS   # nie statsmodels.api: Windows blokuje jeden z jego modułów (_ets_smooth)
from statsmodels.tools.tools import add_constant
from scipy import stats


def diebold_mariano(loss_a: pd.Series, loss_b: pd.Series, lags: int | None = None) -> dict:
    """Średnia d = strata_a - strata_b; d < 0 -> model a lepszy. Statystyka z błędem HAC."""
    d = (loss_a - loss_b).dropna()
    lags = lags if lags is not None else int(np.floor(4 * (len(d) / 100) ** (2 / 9)))
    r = OLS(d.to_numpy(), np.ones(len(d))).fit(cov_type="HAC", cov_kwds={"maxlags": lags})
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


def model_confidence_set(losses: pd.DataFrame, alpha: float = 0.10, B: int = 2000, block: int = 10,
                         seed: int = 0) -> pd.DataFrame:
    """Model Confidence Set (Hansen, Lunde i Nason, 2011), statystyka T_max, bootstrap blokowy (kołowy).

    losses: wiersze = okresy, kolumny = modele (te same dni). Zwraca p-wartość MCS każdego modelu
    i przynależność do zbioru (p >= alpha) - zbioru modeli, których nie da się statystycznie odróżnić
    od najlepszego. Blok bootstrapu ~ długość autokorelacji strat (przy nakładających się prognozach
    co najmniej horyzont)."""
    L = losses.dropna().to_numpy()
    T, M = L.shape
    rng = np.random.default_rng(seed)
    n_blocks = int(np.ceil(T / block))
    idx = np.empty((B, n_blocks * block), dtype=int)
    for b in range(B):
        starts = rng.integers(0, T, n_blocks)
        idx[b] = ((starts[:, None] + np.arange(block)[None, :]) % T).ravel()
    idx = idx[:, :T]
    mean_L = L.mean(axis=0)
    boot_means = np.stack([L[i].mean(axis=0) for i in idx])          # (B, M)
    alive = list(range(M))
    pvals = np.zeros(M)
    p_run = 0.0
    while len(alive) > 1:
        a = np.array(alive)
        d = mean_L[a] - mean_L[a].mean()                              # strata względem średniej zbioru
        db = boot_means[:, a] - boot_means[:, a].mean(axis=1, keepdims=True)
        se = np.sqrt(((db - d) ** 2).mean(axis=0))
        t = d / se
        t_star = ((db - d) / se).max(axis=1)
        p = float((t_star >= t.max()).mean())
        p_run = max(p_run, p)
        worst = a[np.argmax(t)]
        pvals[worst] = p_run
        alive.remove(worst)
    pvals[alive[0]] = 1.0
    return pd.DataFrame({"p_MCS": pvals, "w_zbiorze": pvals >= alpha}, index=losses.columns)


def clark_west(y: pd.Series, f_small: pd.Series, f_big: pd.Series, lags: int | None = None) -> dict:
    """Test Clarka i Westa (2007) dla prognoz z modeli zagnieżdżonych (model duży = mały + zmienne).

    H0: dodatkowe zmienne nie poprawiają prognozy (równy błąd kwadratowy w populacji). Statystyka:
    f_t = e_small^2 - [e_big^2 - (f_small - f_big)^2], test jednostronny średniej f_t > 0 z błędem HAC.
    Poprawka (f_small - f_big)^2 usuwa szum z estymacji dodatkowych parametrów, który pod H0 zawyża
    błąd dużego modelu - dlatego test Diebolda-Marianoa jest tu zbyt ostrożny."""
    d = pd.concat([y, f_small, f_big], axis=1).dropna()
    yy, fs, fb = (d.iloc[:, i].to_numpy() for i in range(3))
    f = (yy - fs) ** 2 - ((yy - fb) ** 2 - (fs - fb) ** 2)
    lags = lags if lags is not None else int(np.floor(4 * (len(f) / 100) ** (2 / 9)))
    r = OLS(f, np.ones(len(f))).fit(cov_type="HAC", cov_kwds={"maxlags": lags})
    t = float(r.tvalues[0])
    return {"CW": t, "p": float(stats.norm.sf(t)), "mspe_small": float(((yy - fs) ** 2).mean()),
            "mspe_big": float(((yy - fb) ** 2).mean()), "n": len(f)}


def fz0_loss(ret: pd.Series, var: pd.Series, es: pd.Series, level: float) -> pd.Series:
    """Łączna strata VaR i ES (FZ0; Fissler i Ziegel, 2016; Patton, Ziegel i Chen, 2019).

    Ściśle spójna funkcja straty dla pary (VaR, ES) - jedyny sposób, by uczciwie porównywać prognozy
    ES (sam ES nie jest elicytowalny). Wymaga ES < 0 (lewy ogon zwrotów). Niżej = lepiej."""
    hit = (ret <= var).astype(float)
    return -hit * (var - ret) / (level * es) + var / es + np.log(-es) - 1


def es_backtest(ret: pd.Series, var: pd.Series, es: pd.Series, sigma: pd.Series, B: int = 5000, seed: int = 0) -> dict:
    """Test ES McNeila i Freya (2000): w dniach przekroczenia VaR standaryzowana nadwyżka straty
    (zwrot - ES) / sigma powinna mieć średnią 0. Średnia < 0 = ES zaniża ryzyko. Test jednostronny,
    p z bootstrapu (wycentrowane reszty), bo przekroczeń jest mało."""
    d = pd.concat([ret, var, es, sigma], axis=1).dropna()
    r, v, e, s = (d.iloc[:, i].to_numpy() for i in range(4))
    x = ((r - e) / s)[r <= v]
    if len(x) < 3:
        return {"n_hits": len(x), "mean": np.nan, "p": np.nan}
    rng = np.random.default_rng(seed)
    xc = x - x.mean()
    boot = rng.choice(xc, size=(B, len(x)), replace=True).mean(axis=1)
    return {"n_hits": len(x), "mean": float(x.mean()), "p": float((boot <= x.mean()).mean())}
