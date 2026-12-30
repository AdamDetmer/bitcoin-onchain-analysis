"""Czy Bitcoin spada razem z giełdą właśnie wtedy, gdy jest najgorzej (trzecia lista pomysłów, pkt 23; H7).

Korelacja nie odróżnia wspólnych wzrostów od wspólnych krachów. Mierzymy współzależność w ogonach: jak często BTC ma dzień z najgorszych q% swoich dni,
gdy S&P 500 (albo złoto) ma dzień z najgorszych q% swoich. Przy braku związku byłoby to q%.
Analiza jest OPISOWA: przedziały zamiast wartości p, bez nowego testu w rejestrze.

USTALONE PRZED URUCHOMIENIEM (30.12.2026):
  - zwroty z sesji na sesję, BTC z godziny 16:00 w Nowym Jorku (src.macro.data), więc te same godziny dla obu rynków;
  - okresy: 08.2017-2019, 2020-10.01.2024, od 11.01.2024 (ETF-y); rangi liczone wewnątrz okresu; q = 10% (główne) i 5%;
  - dolny ogon (razem w dół) i górny (razem w górę), 90-procentowe przedziały z bootstrapu blokowego (bloki 10 sesji, 2000 losowań);
  - punkt odniesienia: ile wspólnych dni dałby rozkład normalny o tej samej korelacji rang. Dopiero nadwyżka ponad to oznacza, że w krachu związek
    jest mocniejszy niż zwykle
    (przedział samej nadwyżki, z korelacją liczoną w każdym losowaniu, dodany po pierwszym uruchomieniu);
  - dopasowana kopuła t Studenta (stopnie swobody i współczynnik zależności ogonowej) jako druga miara;
  - najgorsze 10 sesji S&P 500 w każdym okresie: średni zwrot BTC i liczba dni, w których BTC też spadł.

Uruchomienie z katalogu głównego repo (CPU, poniżej 1 min):
    python -m src.macro.tail_dependence
Wynik: data/processed/macro/tail_dependence.json
"""
import json
import os

import numpy as np
import pandas as pd
from scipy.optimize import minimize_scalar
from scipy.stats import multivariate_normal, norm, rankdata, t as student

from src.macro.data import daily_frame

OUT = os.path.join("data", "processed", "macro", "tail_dependence.json")
PERIODS = {"2017–2019": ("2017-08-18", "2019-12-31"), "2020 – przed ETF-ami": ("2020-01-01", "2024-01-10"), "po ETF-ach": ("2024-01-11", "2100-01-01")}
QS, BLOCK, BOOT, SEED = (0.10, 0.05), 10, 2000, 42


def joint_share(a: np.ndarray, b: np.ndarray, q: float, low: bool) -> float:
    """P(BTC w swoim skrajnym q | drugi rynek w swoim skrajnym q); dni w obu ogonach / dni w ogonie drugiego rynku."""
    if low:
        A, B = a <= np.quantile(a, q), b <= np.quantile(b, q)
    else:
        A, B = a >= np.quantile(a, 1 - q), b >= np.quantile(b, 1 - q)
    return float((A & B).sum() / B.sum())


def gaussian_share(rho: float, q: float) -> float:
    z = norm.ppf(q)
    return float(multivariate_normal.cdf([z, z], mean=[0, 0], cov=[[1, rho], [rho, 1]]) / q)


def t_copula(a: np.ndarray, b: np.ndarray) -> tuple[float, float, float]:
    """Korelacja z tau Kendalla, stopnie swobody z największej wiarygodności; zwraca (rho, nu, lambda dolna = górna)."""
    tau = pd.Series(a).corr(pd.Series(b), method="kendall")
    rho, n = float(np.sin(np.pi * tau / 2)), len(a)
    u, v = (pd.Series(x).rank().to_numpy() / (n + 1) for x in (a, b))

    def nll(lnu: float) -> float:
        from scipy.special import gammaln
        nu = np.exp(lnu)
        x, y = student.ppf(u, nu), student.ppf(v, nu)
        c = gammaln((nu + 2) / 2) + gammaln(nu / 2) - 2 * gammaln((nu + 1) / 2) - 0.5 * np.log(1 - rho ** 2)
        return -float(np.sum(c - (nu + 2) / 2 * np.log1p((x * x + y * y - 2 * rho * x * y) / (nu * (1 - rho ** 2))) + (nu + 1) / 2 * (np.log1p(x * x / nu) + np.log1p(y * y / nu))))
    nu = float(np.exp(minimize_scalar(nll, bounds=(np.log(2.05), np.log(200)), method="bounded").x))
    return rho, nu, float(2 * student.cdf(-np.sqrt((nu + 1) * (1 - rho) / (1 + rho)), nu + 1))


def main() -> None:
    D = daily_frame()
    rng = np.random.default_rng(SEED)
    rows, worst, cop = [], [], []
    for other in ("S&P 500", "złoto"):
        for name, (s, e) in PERIODS.items():
            d = D.loc[s:e, ["BTC", other]].dropna()
            a, b, n = d["BTC"].to_numpy(), d[other].to_numpy(), len(d)
            starts = rng.integers(0, n, size=(BOOT, int(np.ceil(n / BLOCK))))
            idx = ((starts[:, :, None] + np.arange(BLOCK)) % n).reshape(BOOT, -1)[:, :n]
            rs = float(d.corr(method="spearman").iloc[0, 1])
            rg = 2 * np.sin(np.pi * rs / 6)                                  # korelacja normalna o tej samej korelacji rang
            grid = np.linspace(-0.6, 0.95, 156)
            rb = np.array([2 * np.sin(np.pi * np.corrcoef(rankdata(a[i]), rankdata(b[i]))[0, 1] / 6) for i in idx])          # korelacja w każdym losowaniu
            for q in QS:
                g = gaussian_share(rg, q)
                gb = np.interp(rb, grid, [gaussian_share(x, q) for x in grid])
                for low in (True, False):
                    bs = np.array([joint_share(a[i], b[i], q, low) for i in idx])
                    rows.append({"rynek": other, "okres": name, "sesje": n, "ogon": "dolny" if low else "górny", "q": q, "udzial": joint_share(a, b, q, low), "od": float(np.quantile(bs, .05)), "do": float(np.quantile(bs, .95)),
                                 "przy_rozkladzie_normalnym": g, "nadwyzka_od": float(np.quantile(bs - gb, .05)), "nadwyzka_do": float(np.quantile(bs - gb, .95)), "dni_w_ogonie": int(round(q * n)), "korelacja_rang": rs})
            rho, nu, lam = t_copula(a, b)
            cop.append({"rynek": other, "okres": name, "rho": rho, "stopnie_swobody": nu, "zaleznosc_ogonowa": lam})
            w = d.nsmallest(10, other)
            worst.append({"rynek": other, "okres": name, "sredni_spadek_rynku_pct": float(w[other].mean()), "sredni_zwrot_btc_pct": float(w["BTC"].mean()), "btc_tez_spadl": int((w["BTC"] < 0).sum()), "zwykly_zwrot_btc_pct": float(d["BTC"].mean()),
                          "dni": [{"data": f"{i:%Y-%m-%d}", "rynek": float(r[other]), "btc": float(r["BTC"])} for i, r in w.iterrows()]})
    pd.set_option("display.width", 220)
    print(pd.DataFrame(rows).round(3).to_string(index=False)); print(pd.DataFrame(cop).round(3).to_string(index=False)); print(pd.DataFrame(worst).drop(columns="dni").round(2).to_string(index=False))
    json.dump({"ogony": rows, "kopula_t": cop, "najgorsze_10": worst, "do": f"{D.index[-1]:%Y-%m-%d}"}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
