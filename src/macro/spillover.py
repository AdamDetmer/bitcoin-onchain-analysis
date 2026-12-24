"""Indeks przepływu szoków (spillover) Diebolda i Yilmaza (2012) z uogólnionej dekompozycji wariancji
błędu prognozy (Koop, Pesaran i Potter, 1996; Pesaran i Shin, 1998) - niezależnej od kolejności zmiennych.

theta_ij(H) = sigma_jj^-1 * sum_h (e_i' A_h S e_j)^2 / sum_h (e_i' A_h S A_h' e_i), wiersze normowane do 1.
  całkowity spillover = suma poza przekątną / N * 100  (jaka część wariancji prognozy pochodzi z szoków
                         innych rynków)
  kierunkowy "do i"    = suma wiersza i poza przekątną ("od innych do i")
  kierunkowy "od j"    = suma kolumny j poza przekątną ("od j do innych")
  netto j              = od j - do j
"""
import numpy as np
import pandas as pd
from statsmodels.tsa.vector_ar.var_model import VAR


def gfevd(data: pd.DataFrame, lags: int = 2, horizon: int = 10) -> pd.DataFrame:
    res = VAR(data).fit(lags)
    A = res.ma_rep(horizon - 1)                     # (H, N, N)
    S = res.sigma_u.to_numpy() if hasattr(res.sigma_u, "to_numpy") else np.asarray(res.sigma_u)
    N = S.shape[0]
    num = np.zeros((N, N))
    den = np.zeros(N)
    for h in range(horizon):
        AS = A[h] @ S
        num += AS ** 2 / np.diag(S)[None, :]
        den += np.diag(A[h] @ S @ A[h].T)
    theta = num / den[:, None]
    theta = theta / theta.sum(axis=1, keepdims=True)
    return pd.DataFrame(theta, index=data.columns, columns=data.columns)


def spillover_table(theta: pd.DataFrame) -> dict:
    N = len(theta)
    off = theta.to_numpy() * (1 - np.eye(N))
    to_i = pd.Series(off.sum(axis=1) * 100, index=theta.index)        # od innych do i
    from_j = pd.Series(off.sum(axis=0) * 100, index=theta.columns)    # od j do innych
    return {"total": off.sum() / N * 100, "do": to_i, "od": from_j, "netto": from_j - to_i}


def rolling_spillover(data: pd.DataFrame, window: int = 250, step: int = 5, lags: int = 2, horizon: int = 10,
                      focus: str = "BTC") -> pd.DataFrame:
    """Kroczący indeks: całkowity spillover i przepływy do/od wybranej zmiennej (focus)."""
    rows = []
    d = data.dropna()
    for end in range(window, len(d) + 1, step):
        w = d.iloc[end - window:end]
        try:
            t = spillover_table(gfevd(w, lags, horizon))
        except Exception:
            continue
        rows.append({"date": w.index[-1], "całkowity": t["total"], f"do {focus}": t["do"][focus],
                     f"od {focus}": t["od"][focus], f"netto {focus}": t["netto"][focus]})
    return pd.DataFrame(rows).set_index("date")
