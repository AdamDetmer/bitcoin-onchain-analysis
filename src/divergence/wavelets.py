"""H4, opis: w jakich latach i w jakiej skali czasu niezgoda grup idzie w parze ze zmiennością (koherencja falkowa, trzecia lista pomysłów, pkt 28).

Koherencja falkowa (Torrence i Compo, 1998; Grinsted i in., 2004) to odpowiednik kwadratu korelacji liczony osobno dla każdego dnia i każdej długości cyklu.
OPIS poza listą testów głównych. USTALONE PRZED URUCHOMIENIEM (30.12.2026):
  - falka Morleta (omega = 6), cykle od 4 do 256 dni, 12 skal na oktawę; szeregi: logarytm dziennej zmienności zrealizowanej BTC oraz
    (1) niezgoda grup (div_rozrzut), (2) nastrój tłumu; oba szeregi zamienione na rangi normalne, luki do 5 dni uzupełnione liniowo;
  - "silny związek" = koherencja ponad 95. percentyl z 300 par niezależnych szeregów o tej samej autokorelacji AR(1), osobno dla każdej skali;
    przypadkowo silny byłby więc ok. 5% powierzchni mapy;
  - obszar zniekształcony brzegiem próby pomijamy;
  - główna liczba: udział silnego związku w pasmach 4-16, 16-64 i 64-256 dni, przed ETF-ami i po nich; do tego kto prowadzi (faza) tam, gdzie związek jest silny:
    dodatni wynik = miara nastroju wyprzedza zmienność.
Ważne: to miara związku w obie strony i z użyciem całej próby. Nie dowodzi, że niezgoda pozwala PROGNOZOWAĆ zmienność.

Uruchomienie z katalogu głównego repo (CPU, ok. 1 min):
    python -m src.divergence.wavelets
Wynik: data/processed/divergence/wavelets.json, wavelets.npz (mapy do wykresu)
"""
import json
import os

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.ndimage import uniform_filter1d
from scipy.stats import norm

OUT = os.path.join("data", "processed", "divergence")
W0, PER = 6.0, 2 ** np.arange(2, 8 + 1e-9, 1 / 12)
FOURIER = 4 * np.pi / (W0 + np.sqrt(2 + W0 ** 2))
SC = PER / FOURIER
BANDS, SIM, ETF = {"4–16 dni": (4, 16), "16–64 dni": (16, 64), "64–256 dni": (64, 257)}, 300, pd.Timestamp("2024-01-11")


def cwt(x: np.ndarray) -> np.ndarray:
    n = len(x); m = 2 ** int(np.ceil(np.log2(2 * n)))
    w = 2 * np.pi * np.fft.fftfreq(m); X = np.fft.fft(x - x.mean(), m)
    psi = np.pi ** -0.25 * np.exp(-0.5 * (SC[:, None] * w - W0) ** 2) * (w > 0) * np.sqrt(2 * np.pi * SC[:, None])
    return np.fft.ifft(X * psi, axis=1)[:, :n]


def smooth(W: np.ndarray) -> np.ndarray:
    """Wygładzanie w czasie (okno Gaussa zależne od skali) i po skalach (0,6 oktawy)."""
    n = W.shape[1]; m = 2 ** int(np.ceil(np.log2(2 * n)))
    w = 2 * np.pi * np.fft.fftfreq(m)
    S = np.fft.ifft(np.fft.fft(W, m, axis=1) * np.exp(-0.5 * (SC[:, None] * w) ** 2), axis=1)[:, :n]
    return uniform_filter1d(S.real, 7, axis=0, mode="nearest") + 1j * uniform_filter1d(S.imag, 7, axis=0, mode="nearest")


def coherence(a: np.ndarray, b: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    A, B, s = cwt(a), cwt(b), SC[:, None]
    X = smooth(A * B.conj() / s)
    return np.abs(X) ** 2 / (smooth(np.abs(A) ** 2 / s).real * smooth(np.abs(B) ** 2 / s).real), np.angle(X)


def rank_normal(s: pd.Series) -> np.ndarray:
    return norm.ppf((s.rank() - 0.5) / len(s)).astype(float)


def ar1(phi: float, n: int, rng) -> np.ndarray:
    from scipy.signal import lfilter
    return lfilter([1], [1, -phi], rng.standard_normal(n + 500))[500:]


def surrogate(pa: float, pb: float, n: int, seed: int, inside: np.ndarray) -> np.ndarray:
    rng = np.random.default_rng(seed)
    C = coherence(ar1(pa, n, rng), ar1(pb, n, rng))[0]
    return np.array([np.quantile(c[k], np.linspace(0, 1, 201)) for c, k in zip(C, inside)])                       # rozkład koherencji w każdej skali


def main() -> None:
    from src.divergence.index import build_index
    panel = pd.read_parquet("data/processed/sentiment_panel.parquet").sort_values("date")
    p, I = panel.set_index("date"), build_index(panel).set_index("date")
    rv = next(c for c in ("rv_5m", "rv", "realized_vol", "rv_daily") if c in p)
    res, maps = [], {}
    for key, name in (("div_rozrzut", "niezgoda grup"), ("tlum", "nastrój tłumu")):
        d = pd.concat([I[key].rename("x"), np.log(p[rv].where(p[rv] > 0)).rename("v")], axis=1).loc["2018-01-01":].interpolate(limit=5).dropna()
        assert (d.index[1:] - d.index[:-1] == pd.Timedelta(days=1)).all(), "luka w szeregu"
        a, b, n = rank_normal(d["x"]), rank_normal(d["v"]), len(d)
        edge = np.minimum(np.arange(n), np.arange(n)[::-1])
        inside = edge[None, :] > np.sqrt(2) * SC[:, None]                                                          # poza stożkiem wpływu brzegu
        C, ph = coherence(a, b)
        phi = [float(pd.Series(x).autocorr(1)) for x in (a, b)]
        Q = np.mean(Parallel(n_jobs=8)(delayed(surrogate)(*phi, n, s, inside) for s in range(SIM)), axis=0)
        strong = (C > Q[:, 190:191]) & inside                                                                      # 95. percentyl
        lead = ph / (2 * np.pi) * PER[:, None]                                                                     # dni; > 0: x wyprzedza v
        for per, m in (("przed ETF-ami", d.index < ETF), ("po ETF-ach", d.index >= ETF)):
            for bn, (lo, hi) in BANDS.items():
                k = (PER >= lo) & (PER < hi)
                S, In = strong[k][:, m], inside[k][:, m]
                z = np.exp(1j * ph[k][:, m][S]).mean() if S.any() else np.nan
                res.append({"miara": name, "okres": per, "pasmo": bn, "silny_zwiazek_pct": float(100 * S.sum() / In.sum()), "srednia_koherencja": float(C[k][:, m][In].mean()), "poziom_z_przypadku": float(np.mean(Q[k, 100])),
                            "faza_stopnie": float(np.degrees(np.angle(z))) if S.any() else None, "zgodnosc_fazy": float(abs(z)) if S.any() else None, "wyprzedzenie_dni": float(np.median(lead[k][:, m][S])) if S.any() else None})
        maps |= {f"{key}_C": C.astype("float32"), f"{key}_strong": strong, f"{key}_inside": inside, f"{key}_daty": d.index.to_numpy()}
        print(name, d.index[0].date(), d.index[-1].date(), n, "AR(1):", [round(x, 2) for x in phi])
    # kontrola wzoru: dwa szeregi, z których pierwszy wyprzedza drugi o 5 dni w cyklu 40 dni
    t = np.arange(1500); g = np.random.default_rng(1)
    c, f = coherence(np.sin(2 * np.pi * t / 40) + 0.5 * g.standard_normal(1500), np.sin(2 * np.pi * (t - 5) / 40) + 0.5 * g.standard_normal(1500))
    j = int(np.argmin(abs(PER - 40))); print("kontrola: koherencja", round(float(c[j, 700]), 2), "wyprzedzenie (powinno być 5):", round(float(f[j, 700] / 2 / np.pi * PER[j]), 1))
    pd.set_option("display.width", 200); print(pd.DataFrame(res).round(2).to_string(index=False))
    os.makedirs(OUT, exist_ok=True)
    np.savez_compressed(os.path.join(OUT, "wavelets.npz"), okresy=PER, **maps)
    json.dump({"wyniki": res}, open(os.path.join(OUT, "wavelets.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
