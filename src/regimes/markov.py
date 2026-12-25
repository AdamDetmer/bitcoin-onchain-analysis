"""Modele Markov-switching: stała średnia i wariancja w reżimie albo GARCH / GJR w reżimie (MS-GARCH),
z opcjonalnymi przejściami zależnymi od zmiennych (TVTP). Jeden silnik dla wszystkich modeli reżimów.

Reżim k:
    y_t | S_t = k  =  mu_k + sqrt(h_{k,t}) * z_t,   z_t ~ N(0,1) albo standaryzowany t(nu_k)
    model="const":  h_{k,t} = sigma2_k                                  (Hamilton, 1989)
    model="garch":  h_{k,t} = omega_k + alpha_k e_{k,t-1}^2 + beta_k h_{k,t-1}
    model="gjr":    jak garch + gamma_k * 1[e_{k,t-1} < 0] * e_{k,t-1}^2
GARCH w reżimach według Haasa, Mittnika i Paolelli (2004): każdy reżim ma własne równanie liczone
równolegle na tych samych danych, więc wiarygodność liczy się filtrem Hamiltona, jak w pakiecie R
MSGARCH (Ardia i in., 2019). K = 1 daje zwykły GARCH / GJR - porównanie z jednym i wieloma reżimami
używa tego samego kodu.

Przejścia (TVTP, tylko K = 2; Diebold, Lee i Weinbach, 1994; Filardo, 1994):
    P(S_t = i | S_{t-1} = i) = logistic(a_i + b_i' z_{t-1})
Zmienne z wchodzą z opóźnieniem o jeden okres i są standaryzowane (b = efekt 1 odchylenia std.).

Estymacja: największa wiarygodność, kilka startów (w tym start w kształcie "krótkich wybuchów"
zmienności - drugi typowy kształt rozwiązania), L-BFGS-B -> Nelder-Mead -> BFGS.
Testy zagnieżdżone (tvtp_test) inicjują modele krzyżowo, żeby LR nie wynikał z trafienia gorszego
optimum lokalnego w jednym z modeli.

Reżimy porządkujemy po estymacji: order_by="vol" - rosnąco według typowej zmienności w reżimie
(średnia h ważona prawdopodobieństwem wygładzonym), order_by="mean" - rosnąco według mu.
Reżim 0 jest więc spokojny, a ostatni - burzliwy.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
from numba import njit
from scipy import stats
from scipy.optimize import minimize

PERSIST_MAX = 0.9995


@njit(cache=True)
def _logpdf(e2: float, h: float, nu: float) -> float:
    if nu <= 0.0 or nu > 1e6:        # rozkład normalny; dla bardzo dużych nu różnica lgamma to już sam błąd zaokrąglenia
        return -0.5 * (math.log(2.0 * math.pi * h) + e2 / h)
    s = (nu - 2.0) * h
    return (math.lgamma(0.5 * (nu + 1.0)) - math.lgamma(0.5 * nu) - 0.5 * math.log(math.pi * s)
            - 0.5 * (nu + 1.0) * math.log1p(e2 / s))


@njit(cache=True)
def _filter(y, mu, omega, alpha, gamma, beta, nu, P, p0, h0):
    """Filtr Hamiltona. P: (T, K, K), P[t, i, j] = P(S_t = j | S_{t-1} = i); h0: (K,).
    Zwraca też lls[t] = log f(y_t | informacja do t-1) - predykcyjny log score dla każdego okresu."""
    T = y.shape[0]
    K = omega.shape[0]
    h = np.empty((T, K))
    pred = np.empty((T, K))
    filt = np.empty((T, K))
    joint = np.empty(K)
    lls = np.empty(T)
    ll = 0.0
    for t in range(T):
        if t == 0:
            for k in range(K):
                h[0, k] = h0[k]
                pred[0, k] = p0[k]
        else:
            for k in range(K):
                e = y[t - 1] - mu[k]
                neg = 1.0 if e < 0.0 else 0.0
                h[t, k] = omega[k] + (alpha[k] + gamma[k] * neg) * e * e + beta[k] * h[t - 1, k]
            for j in range(K):
                s = 0.0
                for i in range(K):
                    s += filt[t - 1, i] * P[t, i, j]
                pred[t, j] = s
        m = -1e300
        for k in range(K):
            e = y[t] - mu[k]
            joint[k] = math.log(max(pred[t, k], 1e-300)) + _logpdf(e * e, h[t, k], nu[k])
            if joint[k] > m:
                m = joint[k]
        tot = 0.0
        for k in range(K):
            joint[k] = math.exp(joint[k] - m)
            tot += joint[k]
        lls[t] = m + math.log(tot)
        ll += lls[t]
        for k in range(K):
            filt[t, k] = joint[k] / tot
    return ll, h, pred, filt, lls


@njit(cache=True)
def _smooth(filt, pred, P):
    """Wygładzanie Kima: P(S_t | cała próba)."""
    T, K = filt.shape
    sm = np.empty((T, K))
    sm[T - 1] = filt[T - 1]
    for t in range(T - 2, -1, -1):
        tot = 0.0
        for i in range(K):
            s = 0.0
            for j in range(K):
                s += P[t + 1, i, j] * sm[t + 1, j] / max(pred[t + 1, j], 1e-300)
            sm[t, i] = filt[t, i] * s
            tot += sm[t, i]
        for i in range(K):
            sm[t, i] /= tot
    return sm


def _sigmoid(x):
    return 1.0 / (1.0 + np.exp(-x))


def stationary(P: np.ndarray) -> np.ndarray:
    """Rozkład ergodyczny macierzy przejść."""
    K = P.shape[0]
    A = np.vstack([P.T - np.eye(K), np.ones(K)])
    b = np.zeros(K + 1)
    b[-1] = 1.0
    return np.clip(np.linalg.lstsq(A, b, rcond=None)[0], 1e-6, 1.0)


@dataclass
class MSResult:
    name: str
    k: int
    loglik: float
    n_params: int
    nobs: int
    params: pd.DataFrame            # wiersze = reżimy 0..K-1 (po uporządkowaniu)
    transition: np.ndarray          # (T, K, K) po uporządkowaniu
    tvtp_coef: pd.DataFrame | None  # współczynniki przejść z błędami (tylko TVTP)
    variance: pd.DataFrame          # h_{k,t}
    predicted: pd.DataFrame         # P(S_t | t-1)
    filtered: pd.DataFrame          # P(S_t | t)
    smoothed: pd.DataFrame          # P(S_t | T)
    x: np.ndarray = field(repr=False)          # parametry w przestrzeni estymacji (przed uporządkowaniem)
    y: pd.Series = field(repr=False)
    z_cols: list = field(default_factory=list)
    order: np.ndarray = field(default=None, repr=False)     # kolejność reżimów: wyjście[k] = surowy[order[k]]
    h0: float = 0.0                                         # wariancja startowa (GARCH) z próby uczącej
    z_mean: np.ndarray | None = field(default=None, repr=False)   # standaryzacja z z próby uczącej
    z_std: np.ndarray | None = field(default=None, repr=False)
    loglik_t: pd.Series | None = field(default=None, repr=False)

    @property
    def aic(self) -> float:
        return -2 * self.loglik + 2 * self.n_params

    @property
    def bic(self) -> float:
        return -2 * self.loglik + math.log(self.nobs) * self.n_params

    def summary(self) -> pd.DataFrame:
        p = self.params.copy()
        if self.k > 1 and self.tvtp_coef is None:
            P = self.transition[0]
            p["p_stay"] = np.diag(P)
            p["duration"] = 1 / (1 - np.diag(P))
            p["ergodic"] = stationary(P)
        return p

    def var_forecast(self, level: float = 0.01) -> pd.Series:
        """Jednookresowy VaR (kwantyl y) z mieszaniny reżimów - tylko informacja do t-1."""
        mu = self.params["mu"].to_numpy() if "mu" in self.params else np.zeros(self.k)
        nu = self.params["nu"].to_numpy() if "nu" in self.params else np.zeros(self.k)
        q = mixture_quantile(self.predicted.to_numpy(), self.variance.to_numpy(), mu, nu, level)
        return pd.Series(q, index=self.y.index, name=f"VaR{level:g}")


def mixture_quantile(w: np.ndarray, h: np.ndarray, mu: np.ndarray, nu: np.ndarray, level: float) -> np.ndarray:
    """Kwantyl mieszaniny reżimów (wagi w, wariancje h: (T, K); nu <= 0 = rozkład normalny) - bisekcja."""
    K = h.shape[1]

    def cdf(q):
        out = np.zeros(len(q))
        for k in range(K):
            if nu[k] > 0:
                sc = np.sqrt(h[:, k] * (nu[k] - 2) / nu[k])
                out += w[:, k] * stats.t.cdf((q - mu[k]) / sc, nu[k])
            else:
                out += w[:, k] * stats.norm.cdf((q - mu[k]) / np.sqrt(h[:, k]))
        return out

    lo = mu.min() - 25 * np.sqrt(h.max(axis=1))
    hi = np.full(len(lo), mu.max())
    for _ in range(60):
        mid = 0.5 * (lo + hi)
        below = cdf(mid) < level
        lo, hi = np.where(below, mid, lo), np.where(below, hi, mid)
    return 0.5 * (lo + hi)


class MarkovSwitching:
    """model: const | garch | gjr; dist: norm | t; mean: średnia zależna od reżimu;
    n_z: liczba zmiennych sterujących przejściami (0 = przejścia stałe; >0 tylko dla k = 2)."""

    def __init__(self, k: int = 2, model: str = "const", dist: str = "norm", mean: bool | None = None,
                 n_z: int = 0, order_by: str = "vol"):
        if model not in ("const", "garch", "gjr") or dist not in ("norm", "t"):
            raise ValueError("model: const|garch|gjr, dist: norm|t")
        if n_z and k != 2:
            raise ValueError("TVTP tylko dla k=2")
        self.k, self.model, self.dist, self.n_z, self.order_by = k, model, dist, n_z, order_by
        self.mean = (model == "const") if mean is None else mean

    @property
    def name(self) -> str:
        base = {"const": "MS", "garch": "GARCH", "gjr": "GJR"}[self.model]
        base += "-t" if self.dist == "t" else ("-N" if self.model != "const" else "")
        if self.k == 1:
            return base
        if self.model == "const":
            base = f"MS({self.k})" + base[2:]
        else:
            base = f"MS({self.k})-{base}"
        return base + (f"-TVTP" if self.n_z else "")

    # --- parametryzacja bez ograniczeń -------------------------------------------------------
    def _n_regime(self) -> int:
        n = int(self.mean) + (self.dist == "t")
        return n + {"const": 1, "garch": 3, "gjr": 4}[self.model]

    def _unpack(self, x, z, T):
        K, m = self.k, self._n_regime()
        mu, omega, alpha, gamma, beta = (np.zeros(K) for _ in range(5))
        nu = -np.ones(K)
        for k in range(K):
            r = list(x[k * m:(k + 1) * m])
            if self.mean:
                mu[k] = r.pop(0)
            omega[k] = math.exp(r.pop(0))
            if self.model != "const":
                pers = PERSIST_MAX * _sigmoid(r.pop(0))
                shares = [r.pop(0)] + ([r.pop(0)] if self.model == "gjr" else []) + [0.0]
                w = np.exp(np.array(shares))
                w /= w.sum()
                alpha[k], beta[k] = pers * w[0], pers * w[-1]
                if self.model == "gjr":
                    gamma[k] = 2 * pers * w[1]
            if self.dist == "t":
                nu[k] = 2.05 + math.exp(r.pop(0))
        tr = x[K * m:]
        if K == 1:
            P, p0 = np.ones((T, 1, 1)), np.ones(1)
        elif self.n_z:
            n = self.n_z + 1
            zl = np.vstack([np.zeros((1, self.n_z)), z[:-1]])        # z z okresu t-1 -> przejście w t
            p00 = _sigmoid(tr[0] + zl @ tr[1:n])
            p11 = _sigmoid(tr[n] + zl @ tr[n + 1:2 * n])
            P = np.empty((T, 2, 2))
            P[:, 0, 0], P[:, 0, 1], P[:, 1, 0], P[:, 1, 1] = p00, 1 - p00, 1 - p11, p11
            p0 = stationary(P[1])
        else:
            M = np.zeros((K, K))
            it = iter(tr)
            for i in range(K):
                for j in range(K):
                    if i != j:
                        M[i, j] = next(it)
            M = np.exp(M)
            M /= M.sum(axis=1, keepdims=True)
            P, p0 = np.broadcast_to(M, (T, K, K)), stationary(M)
        h0 = omega.copy() if self.model == "const" else np.full(K, self._h0)
        return mu, omega, alpha, gamma, beta, nu, np.ascontiguousarray(P), p0, h0

    def _start(self, y, rng, jitter, burst=False):
        K, v, mbar = self.k, y.var(), y.mean()
        qs = np.quantile(y, np.linspace(0.2, 0.8, K)) if K > 1 else [mbar]
        x = []
        for k in range(K):
            scale = (0.5 + 1.5 * k / (K - 1)) if K > 1 else 1.0
            pers = 0.97 if k == 0 else 0.9
            if burst and K > 1 and k == K - 1:
                scale, pers = 30.0 if self.model != "const" else 4.0, 0.8
            r = [qs[k]] if self.mean else []
            if self.model == "const":
                r.append(math.log(v * scale / (2.0 if K > 1 else 1.0)))
            else:
                r += [math.log(v * (1 - pers) * scale), math.log(pers / (PERSIST_MAX - pers)), math.log(0.08 / 0.92)]
                if self.model == "gjr":
                    r.append(math.log(0.04 / 0.92))
            if self.dist == "t":
                r.append(math.log(6.0))
            x += r
        if K > 1:
            stay, leave = (2.0, 0.0) if burst else (4.0, 3.0)
            if self.n_z:
                x += [stay] + [0.0] * self.n_z + [leave] + [0.0] * self.n_z
            else:
                tr = np.full((K, K), -4.0)
                if burst:
                    tr[:, K - 1], tr[K - 1, :] = -2.0, 0.0
                x += [tr[i, j] for i in range(K) for j in range(K) if i != j]
        x = np.array(x, dtype=float)
        return x + jitter * rng.standard_normal(len(x))

    def _negll(self, x, y, z):
        try:
            par = self._unpack(x, z, len(y))
        except (OverflowError, ValueError, FloatingPointError):
            return 1e10
        ll = _filter(y, *par)[0]
        return -ll if np.isfinite(ll) else 1e10

    def fit(self, y: pd.Series, z: pd.DataFrame | pd.Series | None = None, n_starts: int = 6,
            seed: int = 0, hessian: bool = True, starts: list | None = None) -> MSResult:
        y = y.dropna().astype(float)
        z_cols: list = []
        zarr = None
        if self.n_z:
            z = z.to_frame() if isinstance(z, pd.Series) else z
            z = z.reindex(y.index).astype(float)
            if z.isna().any().any() or z.shape[1] != self.n_z:
                raise ValueError("z: braki w próbie albo zła liczba kolumn")
            z_cols = list(z.columns)
            self._z_stats = (z.mean().to_numpy(), z.std().to_numpy())
            zarr = ((z - z.mean()) / z.std()).to_numpy()
        else:
            self._z_stats = (None, None)
        yv = y.to_numpy()
        self._h0 = float(yv[:30].var())
        rng = np.random.default_rng(seed)
        x0s = [self._start(yv, rng, 0.0 if s < 2 else 0.5, burst=bool(s % 2)) for s in range(n_starts)]
        best = None
        with np.errstate(all="ignore"):
            for x0 in x0s + list(starts or []):
                r = minimize(self._negll, x0, args=(yv, zarr), method="L-BFGS-B",
                             options={"maxiter": 3000, "maxfun": 60000})
                r = minimize(self._negll, r.x, args=(yv, zarr), method="Nelder-Mead",
                             options={"maxiter": 4000, "xatol": 1e-6, "fatol": 1e-7, "adaptive": True})
                r = minimize(self._negll, r.x, args=(yv, zarr), method="BFGS")
                if best is None or r.fun < best.fun:
                    best = r
        return self._result(best.x, y, zarr, z_cols, hessian)

    def _std_errors(self, x, yv, zarr) -> np.ndarray:
        """Błędy standardowe z odwrotności hesjanu numerycznego; przy problemach numerycznych
        (np. trwałość na granicy) próbujemy większego kroku różnicowania."""
        from statsmodels.tools.numdiff import approx_hess3
        for eps in (None, 1e-4, 1e-3):
            try:
                with np.errstate(all="ignore"):
                    H = approx_hess3(x, self._negll, epsilon=eps, args=(yv, zarr))
                    var = np.diag(np.linalg.inv(H))
            except np.linalg.LinAlgError:
                continue
            tail = var[-2 * (self.n_z + 1):]
            if np.all(np.isfinite(tail)) and np.all(tail > 0):
                return np.sqrt(np.clip(var, 0, None))
        return np.full(len(x), np.nan)

    def _result(self, x, y, zarr, z_cols, hessian) -> MSResult:
        yv = y.to_numpy()
        mu, om, al, ga, be, nu, P, p0, h0 = self._unpack(x, zarr, len(yv))
        ll, h, pred, filt, lls = _filter(yv, mu, om, al, ga, be, nu, P, p0, h0)
        sm = _smooth(filt, pred, P)
        typical = (sm * h).sum(axis=0) / sm.sum(axis=0)
        order = np.argsort(mu if self.order_by == "mean" else typical)
        K = self.k
        cols = {}
        if self.mean:
            cols["mu"] = mu
        if self.model == "const":
            cols["sigma2"] = om
        else:
            cols.update({"omega": om, "alpha": al, "gamma": ga, "beta": be, "persistence": al + ga / 2 + be})
            if self.model == "garch":
                del cols["gamma"]
        cols["typical_sd"] = np.sqrt(typical)
        if self.dist == "t":
            cols["nu"] = nu
        params = pd.DataFrame(cols).iloc[order].reset_index(drop=True)
        P = P[:, order][:, :, order]
        names = [f"r{k}" for k in range(K)]
        frame = lambda a: pd.DataFrame(a[:, order], index=y.index, columns=names)   # noqa: E731

        tv = None
        if self.n_z:
            n = self.n_z + 1
            se = np.full(len(x), np.nan)
            if hessian:
                se = self._std_errors(x, yv, zarr)
            rows = []
            for reg, (lab, start) in enumerate([("spokojny", K * self._n_regime()), ("burzliwy", K * self._n_regime() + n)]):
                src = start if order[0] == 0 else (K * self._n_regime() + n if reg == 0 else K * self._n_regime())
                for j, var in enumerate(["stała"] + z_cols):
                    rows.append({"reżim (pozostanie w)": lab, "zmienna": var, "coef": x[src + j], "se": se[src + j]})
            tv = pd.DataFrame(rows)
            tv["t"] = tv["coef"] / tv["se"]
            tv["p"] = 2 * stats.norm.sf(tv["t"].abs())
        return MSResult(name=self.name, k=K, loglik=float(ll), n_params=len(x), nobs=len(yv), params=params,
                        transition=P, tvtp_coef=tv, variance=frame(h), predicted=frame(pred),
                        filtered=frame(filt), smoothed=frame(sm), x=x, y=y, z_cols=z_cols, order=order,
                        h0=self._h0, z_mean=self._z_stats[0], z_std=self._z_stats[1],
                        loglik_t=pd.Series(lls, index=y.index))


# --- prognozy ze stałymi parametrami (ocena poza próbą) ------------------------------------------

def forecast(spec: "MarkovSwitching", res: MSResult, y: pd.Series, z: pd.DataFrame | pd.Series | None = None,
             levels: tuple = (0.01, 0.05)) -> pd.DataFrame:
    """Filtr z parametrami oszacowanymi na próbie uczącej, puszczony po dłuższym szeregu y (od tego samego
    początku). Dla każdego t: prognoza z informacji do t-1 - P(reżim), wariancja mieszaniny, VaR, log score.
    Zmienne z są standaryzowane statystykami z próby uczącej (bez zaglądania w przyszłość)."""
    y = y.astype(float)
    zarr = None
    if spec.n_z:
        z = z.to_frame() if isinstance(z, pd.Series) else z
        z = z.reindex(y.index).astype(float)
        if z.isna().any().any():
            raise ValueError("z: braki w okresie prognozy")
        zarr = ((z.to_numpy() - res.z_mean) / res.z_std)
    spec._h0 = res.h0
    mu, om, al, ga, be, nu, P, p0, h0 = spec._unpack(res.x, zarr, len(y))
    _, h, pred, _, lls = _filter(y.to_numpy(), mu, om, al, ga, be, nu, P, p0, h0)
    o = res.order
    h, pred, mu, nu = h[:, o], pred[:, o], mu[o], nu[o]
    out = pd.DataFrame(pred, index=y.index, columns=[f"p_r{k}" for k in range(res.k)])
    out["mean"] = pred @ mu
    out["var"] = (pred * (h + mu ** 2)).sum(axis=1) - out["mean"] ** 2
    out["logscore"] = lls
    for lv in levels:
        out[f"VaR{lv:g}"] = mixture_quantile(pred, h, mu, nu, lv)
    return out


# --- testy przejść zależnych od zmiennych ---------------------------------------------------------

def _expand(spec: MarkovSwitching, x: np.ndarray, n_from: int, n_to: int) -> np.ndarray:
    """Parametry modelu z n_from zmiennymi przejść -> start dla modelu z n_to zmiennymi.
    Wspólne zmienne są na początku listy; nowe dostają 0, nadmiarowe są usuwane.
    n = 0 oznacza przejścia stałe (parametry x01, x10; p00 = 1/(1+e^x01))."""
    base = x[: spec.k * spec._n_regime()]
    if n_from == 0:
        a0, a1, b0, b1 = -x[-2], -x[-1], np.zeros(0), np.zeros(0)
    else:
        n = n_from + 1
        tr = x[-2 * n:]
        a0, b0, a1, b1 = tr[0], tr[1:n], tr[n], tr[n + 1:]
    if n_to == 0:
        return np.concatenate([base, [-a0, -a1]])
    pad = lambda b: np.concatenate([b, np.zeros(max(n_to - len(b), 0))])[:n_to]   # noqa: E731
    return np.concatenate([base, [a0], pad(b0), [a1], pad(b1)])


def tvtp_test(y: pd.Series, z: pd.DataFrame | pd.Series, controls: pd.DataFrame | None = None,
              model: str = "const", dist: str = "norm", mean: bool | None = None, order_by: str = "vol",
              n_starts: int = 6, base: MSResult | None = None) -> dict:
    """Test LR: czy zmienne z zmieniają prawdopodobieństwa przejść (ponad kontrolami, jeśli podane).

    Model ograniczony: przejścia stałe (controls=None) albo zależne tylko od kontroli.
    Model pełny: przejścia zależne od [kontrole, z]. Oba dwureżimowe, ta sama próba;
    optymalizacje inicjowane krzyżowo (zagnieżdżenie), więc LR >= 0 i nie zależy od pecha w starcie.
    """
    z = z.to_frame() if isinstance(z, pd.Series) else z
    zc = z if controls is None else pd.concat([controls, z], axis=1)
    n_c = 0 if controls is None else controls.shape[1]
    n_f = zc.shape[1]
    kw = dict(k=2, model=model, dist=dist, mean=mean, order_by=order_by)
    restricted = MarkovSwitching(**kw, n_z=n_c)
    full = MarkovSwitching(**kw, n_z=n_f)
    if base is None:
        base = restricted.fit(y, controls, n_starts=n_starts, hessian=False)
    res = full.fit(y, zc, n_starts=n_starts, starts=[_expand(full, base.x, n_c, n_f)])
    alt = restricted.fit(y, controls, n_starts=0, hessian=False, starts=[_expand(full, res.x, n_f, n_c), base.x])
    if alt.loglik > base.loglik:
        base = alt
    df = z.shape[1] * 2
    lr = max(2 * (res.loglik - base.loglik), 0.0)
    return {"base": base, "full": res, "LR": lr, "df": df, "p": float(stats.chi2.sf(lr, df))}
