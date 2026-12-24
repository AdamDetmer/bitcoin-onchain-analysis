"""Czy test na żywo warto prowadzić sekwencyjnie (z prawem do zaglądania)? Symulacja; wynik: NIE.

Problem: zwykły test Diebolda-Mariano liczony co miesiąc "aż wyjdzie" zawyża liczbę fałszywych odkryć. Sekwencja
ufności obejmuje prawdziwą średnią różnicę we WSZYSTKICH dniach naraz, więc można na nią patrzeć w dowolnej chwili
i przedłużyć test po 31.05.2027 bez poprawek.

Wynik (24.12.2026, 4000 okien z bootstrapu blokowego strat po ETF-ach): przy 160 dniach sekwencja wykrywa efekt
historyczny w 5% przypadków (DM na końcu: 28%), a przy braku efektu myli się w którąś stronę w 6% (160 dni) i 13%
(365 dni), bo straty mają grube ogony. DM liczony co 30 dni "aż wyjdzie" podnosi fałszywe odkrycia z 1% do 6%.
Decyzja: jedna ocena główna po zakończeniu testu, podglądy tylko opisowe (prerejestracja, sekcja Zmiany).

Metoda: porównywanie prognoz sekwencyjnie za Choe i Ramdasem (2024, Operations Research 72(4), dod. C), granica
asymptotyczna dla strat nieograniczonych z Waudby-Smitha i in. (2024, Annals of Statistics 52(6), twierdzenie 2.5):
    średnia_t +/- sqrt( 2 (t s2 rho2 + 1) / (t^2 rho2) * log( sqrt(t s2 rho2 + 1) / alfa ) )
s2 - bieżąca wariancja różnic. Gwarancja jest asymptotyczna, więc patrzymy dopiero od MIN_DAYS dni.

Różnica dnia = średnia z trzech poziomów (strata modelu H8 - strata HAR + rynek) / SCALE[poziom], w % straty odniesienia.
SCALE i rho muszą być stałe, ustalone przed testem (tu: dane po ETF-ach); dzielenie przez średnią z okresu testu
zmieniałoby wstecz wcześniejsze różnice.

Uruchomienie z katalogu głównego repo:
    python -m src.risk.sequential            # kilka sekund
"""
from __future__ import annotations

import numpy as np

ALPHA = 0.05
MIN_DAYS = 60


def bound(n: np.ndarray, s2: np.ndarray, rho: float, alpha: float = ALPHA) -> np.ndarray:
    v = n * s2 * rho ** 2 + 1
    return np.sqrt(2 * v / (n ** 2 * rho ** 2) * np.log(np.sqrt(v) / alpha))


def best_rho(s2: float, n: int = 160, alpha: float = ALPHA) -> float:
    """rho, przy którym granica jest najwęższa po n dniach (szukanie po siatce)."""
    grid = np.geomspace(1e-4, 10, 4000)
    return float(grid[np.argmin(bound(n, s2, grid, alpha))])


def confidence_sequence(d: np.ndarray, rho: float, alpha: float = ALPHA):
    """d: różnice w kolejnych dniach (ostatnia oś). Zwraca (średnia, dolna, górna) po każdym dniu."""
    n = np.arange(1, d.shape[-1] + 1)
    m = np.cumsum(d, -1) / n
    s2 = np.maximum(np.cumsum(d ** 2, -1) / n - m ** 2, 1e-12)
    b = bound(n, s2, rho, alpha)
    return m, m - b, m + b


def main() -> None:
    import pandas as pd
    from scipy.stats import norm
    from src.risk.anatomy import _dm_t
    from src.risk.long_eval import ETF, LEVELS, REF, VAR_ES
    from src.risk.placebo import TAIL, _losses
    D = pd.read_parquet(VAR_ES)
    L = {lv: x[x.index >= ETF].dropna() for lv, x in _losses(D[D["model"].isin([REF, TAIL])]).items()}
    scale = {lv: float(x[REF].mean()) for lv, x in L.items()}
    d = 100 * sum((x[TAIL] - x[REF]) / scale[lv] for lv, x in L.items()).to_numpy() / len(LEVELS)
    rho = best_rho(d.var())
    print("SCALE =", {k: round(v, 4) for k, v in scale.items()}, " RHO =", round(rho, 5), f" n = {len(d)}, średnia {d.mean():+.3f}, sd {d.std():.2f}")
    rng, B, block = np.random.default_rng(0), 4000, 10
    for n in (160, 365):
        new = rng.random((B, n)) < 1 / block
        new[:, 0] = True
        pos = np.maximum.accumulate(np.where(new, np.arange(n), 0), axis=1)
        X = d[(np.take_along_axis(rng.integers(0, len(d), (B, n)), pos, 1) + np.arange(n) - pos) % len(d)]
        looks = np.arange(MIN_DAYS, n + 1, 30) - 1
        for name, c in (("brak efektu", 0.0), ("historyczny", 1.0)):
            Y = X - (1 - c) * d.mean()
            _, lo, hi = confidence_sequence(Y, rho)
            cs_better = (hi[:, MIN_DAYS - 1:] < 0).any(1).mean()
            cs_any = ((hi < 0) | (lo > 0))[:, MIN_DAYS - 1:].any(1).mean()
            dm = np.stack([_dm_t(Y[:, :k + 1]) < norm.ppf(ALPHA) for k in looks], 1)
            print(f"{n} dni, {name}: sekwencja - H8 lepszy {cs_better:.3f}, którakolwiek strona {cs_any:.3f}; "
                  f"DM na końcu {dm[:, -1].mean():.3f}, DM co 30 dni 'aż wyjdzie' {dm.any(1).mean():.3f}; "
                  f"szerokość na końcu +/-{np.median(hi[:, -1] - lo[:, -1]) / 2:.2f}%")


if __name__ == "__main__":
    main()
