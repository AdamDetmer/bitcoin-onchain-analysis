"""Historia i test na żywo razem, w ujęciu bayesowskim (pomysł IV-19). Tylko opis: test główny z prerejestracji się nie zmienia.

Efekt = zmiana łącznej straty H8 względem HAR + rynek (%, ujemna = lepiej). Rozkład normalny, wszystko dokładnie:
  1. sceptyczny punkt wyjścia: średnia 0, odch. std. 1 pkt proc. (większość wyników w tej dziedzinie to brak efektu lub ok. 1%);
  2. historia po ETF-ach: średnia z 12 godzin końca doby (src.risk.measure_checks --hours), a nie wynik dla samej północy; dodatkowo błąd
     standardowy powiększony o pierwiastek z 2, bo model powstawał na tych samych danych;
  3. test na żywo: średnia i błąd HAC z dni po 23.12.2026.
Wariant "tylko północ" pokazujemy obok, żeby było widać, ile zależy od punktu 2.

ZAPISANE 24.12.2026, przed pierwszą oceną prognoz na żywo; założeń 1 i 2 nie zmieniamy po obejrzeniu wyników.

Uruchomienie z katalogu głównego repo:
    python -m src.live.bayes [--live EFEKT BLAD]      # np. --live -1.4 3.1 (z src.live.evaluate)
Wynik: data/processed/risk/bayes.json
"""
import argparse
import json
import os

import numpy as np
from scipy.stats import norm

R = os.path.join("data", "processed", "risk")


def update(m: float, s: float, x: float, e: float) -> tuple[float, float]:
    w = 1 / s ** 2 + 1 / e ** 2
    return (m / s ** 2 + x / e ** 2) / w, w ** -0.5


def describe(m: float, s: float) -> dict:
    return {"srednia": m, "sd": s, "przedzial_95": [m - 1.96 * s, m + 1.96 * s], "p_poprawa": float(norm.cdf(-m / s)), "p_poprawa_ponad_1pct": float(norm.cdf((-1 - m) / s))}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", nargs=2, type=float)
    a = ap.parse_args()
    j = json.load(open(os.path.join(R, "day_end_hours.json"), encoding="utf-8"))
    mid = next(x for x in j["tests"] if x["godzina_utc"] == 0 and x["okres"] == "po ETF")
    out = {}
    for name, h in (("12 godzin", j["laczny"]), ("tylko północ", mid)):
        x, e = h["zmiana_pct"], abs(h["zmiana_pct"] / h["t"]) * 2 ** 0.5
        post = update(0.0, 1.0, x, e)
        o = {"historia": {"efekt": x, "blad": e}, "po_historii": describe(*post)}
        if a.live:
            o["po_tescie"] = describe(*update(*post, *a.live))
        else:                                                                    # ile może zmienić pięć miesięcy testu
            se = abs(mid["zmiana_pct"] / mid["t"]) * (1075 / 160) ** 0.5
            o["przyklady"] = {f"wynik na żywo {v:+g}%": describe(*update(*post, v, se)) for v in (-4, 0, 4)} | {"blad_testu": se}
        out[name] = o
    print(json.dumps(out, ensure_ascii=False, indent=1, default=lambda v: float(np.round(v, 3))))
    json.dump(out, open(os.path.join(R, "bayes.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
