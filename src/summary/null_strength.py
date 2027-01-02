"""Brak efektu czy za mało danych? Siła wyników negatywnych (opis, bez nowych testów).

Nieistotne p nie mówi, czy efektu nie ma, czy tylko go nie widać. Dla każdego testu głównego z rejestru, w którym p >= 0,05 i efekt to
zmiana straty prognozy w procentach (minus = poprawa), odtwarzamy błąd standardowy z efektu i wartości p (przybliżenie normalne) i liczymy
największą poprawę zgodną z danymi: jednostronną granicę 95% = efekt - 1,645 * błąd.

Progi wynikają z efektu głównego H8 (2,0% po ETF-ach), a nie z policzonych tu granic:
  - "wyklucza 1%":  granica poniżej 1%, czyli nawet połowa efektu H8 jest niezgodna z danymi;
  - "wyklucza 2%":  granica między 1% i 2%, czyli efektu wielkości H8 nie ma, mniejszy jest możliwy;
  - "nie rozstrzyga": granica co najmniej 2%; danych jest za mało i nie wolno pisać, że efektu nie ma.

Druga część: o ile istotny wynik zawyża efekt (Gelman i Carlin, 2014, błąd typu M). Przy błędzie testu głównego H8 i kilku możliwych
prawdziwych wielkościach efektu: szansa na istotny wynik, średnia wielkość efektu wśród wyników istotnych oraz liczba dni, przy której
szansa na istotny wynik wynosi 80% (błąd maleje z pierwiastkiem z liczby dni, czyli zakładamy rynek podobny do tego po ETF-ach).

Zastrzeżenia: analiza powstała po obejrzeniu wyników (1.01.2027), granice są osobne dla każdego testu (bez poprawki na ich liczbę),
a testy korzystają z tych samych dni. Nie zmienia to żadnego wniosku w rejestrze; mówi tylko, jak mocno wolno go sformułować.

    python -m src.summary.null_strength
Wynik: data/processed/summary/null_strength.json
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from scipy.stats import norm

from src.summary.test_registry import build_primary_registry, rec

OUT = os.path.join("data", "processed", "summary", "null_strength.json")
MAIN = "Nastroje i niezgoda poprawiają VaR/ES po ETF-ach (test główny)"
RAW_P = {"H8 na mocniejszej bazie, z karą L1 (wybrana z 8 wariantów), 2021-2026":      # w rejestrze p po poprawce na 8 wariantów; błąd liczymy z surowego
         lambda: rec("risk/harplus_l1_validation.json", test="HAR+_H8_L1_FZ0 vs REF", okres="2021–2026")()[0]}
NOT_LOSS = {"Treść wiadomości (LLM) zapowiada zwrot w 15 minut"}                       # procent zwrotu, a nie straty prognozy
Z = norm.ppf(0.95)
STRICT, MARGIN = 1.0, 2.0
VERDICTS = ["wyklucza 1%", "wyklucza 2%", "nie rozstrzyga"]


def std_err(effect: float, p: float, sides: int) -> float:
    """Błąd standardowy, przy którym efekt daje podane p. Test jednostronny: małe p oznacza efekt ujemny (poprawę)."""
    z = norm.ppf(p) if sides == 1 else np.sign(effect) * norm.isf(p / 2)
    if effect * z <= 0:
        raise ValueError(f"znak efektu {effect} nie zgadza się z p = {p}")
    return effect / z


def verdict(limit: float) -> str:
    return VERDICTS[0] if limit < STRICT else VERDICTS[1] if limit < MARGIN else VERDICTS[2]


def exaggeration(true: float, se: float) -> tuple[float, float]:
    """Szansa na p < 0,05 (jednostronnie) i ile razy efekt istotny jest średnio większy od prawdziwego."""
    a = Z - true / se                                                                  # efekt jako wielkość poprawy, próg = Z * se
    power = norm.sf(a)
    return power, (true + se * norm.pdf(a) / power) / true


def days_needed(true: float, se: float, n: int, power: float = 0.80) -> int:
    """Ile dni daje zadaną szansę na istotny wynik, jeśli przy n dniach błąd wynosi se."""
    return int(np.ceil(n * (se * (Z + norm.ppf(power)) / true) ** 2))


def build() -> dict:
    from src.summary.negative_results import PCT, WHY
    R = build_primary_registry()
    N = R[~R["istotne_5pct"]]
    rows = []
    for r in N.itertuples():
        if WHY.get(r.pytanie, ("",))[0] != PCT or r.pytanie in NOT_LOSS:
            continue
        se = std_err(r.efekt, RAW_P[r.pytanie]() if r.pytanie in RAW_P else r.p, r.strony)
        limit = Z * se - r.efekt
        rows.append({"hipoteza": r.hipoteza, "pytanie": r.pytanie, "zmiana_pct": r.efekt, "blad_pct": se, "najwieksza_poprawa_pct": max(limit, 0.0), "wniosek": verdict(limit)})
    T = pd.DataFrame(rows).sort_values("najwieksza_poprawa_pct")
    m = R[R["pytanie"] == MAIN].iloc[0]
    se = std_err(m["efekt"], m["p"], 1)
    n = rec("risk/anatomy.json", "variants", "n", wariant="pełny model", okres="po ETF")()[0]
    typ = [{"prawdziwy_efekt_pct": t, "szansa_istotnosci": exaggeration(t, se)[0], "zawyzenie": exaggeration(t, se)[1], "dni_na_80pct": days_needed(t, se, n), "lata_na_80pct": days_needed(t, se, n) / 365.25} for t in (2.0, 1.2, 1.0, 0.5)]
    return {"progi_pct": [STRICT, MARGIN], "negatywne": len(N), "w_procentach_straty": len(T), "liczby": {v: int((T["wniosek"] == v).sum()) for v in VERDICTS},
            "testy": T.to_dict("records"), "test_glowny": {"zmiana_pct": m["efekt"], "blad_pct": se, "dni": n, "zawyzenie": typ}}


def main() -> None:
    d = build()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(d, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    pd.set_option("display.width", 220, "display.max_colwidth", 80, "display.max_rows", 200)
    print(pd.DataFrame(d["testy"]).round(2).to_string(index=False))
    print(d["negatywne"], d["w_procentach_straty"], d["liczby"])
    print(round(d["test_glowny"]["blad_pct"], 3), pd.DataFrame(d["test_glowny"]["zawyzenie"]).round(2).to_string(index=False))


if __name__ == "__main__":
    main()
