"""Liczby do LaTeXa prosto z wyników (pomysł 45): po każdym przeliczeniu wystarczy uruchomić ponownie, nic nie przepisujemy ręcznie.

    python -m src.summary.export_latex
Wynik: thesis/slr/latex/wyniki_makra.tex; w pracy: \\input{wyniki_makra} i np. „poprawa wynosi \\HosiemPoETF{} (p = \\HosiemPoETFp{})”.
Nazwy bez cyfr i polskich znaków, bo tylko takie dopuszcza LaTeX. Brak wyniku przerywa skrypt, żeby stara liczba nie została po cichu.
"""
import json
import os
import re

import pandas as pd

OUT = os.path.join("thesis", "slr", "latex", "wyniki_makra.tex")
R = os.path.join("data", "processed", "risk")


def J(name):
    return json.load(open(os.path.join(R, name + ".json"), encoding="utf-8"))


def pct(v, d=1):
    s = f"{abs(v):.{d}f}".replace(".", "{,}")
    sign = "" if float(f"{abs(v):.{d}f}") == 0 else ("-" if v < 0 else "+")
    return f"\\ensuremath{{{sign}{s}}}\\%"


def pv(p):
    return "\\ensuremath{<0{,}001}" if p < 0.001 else "\\ensuremath{" + f"{p:.3f}".replace(".", "{,}") + "}"


def pick(name, **k):
    m = [x for x in J(name)["tests"] if all(x.get(a) == b for a, b in k.items())]
    assert len(m) == 1, (name, k, len(m))
    return m[0]


def main() -> None:
    M: dict[str, str] = {}

    def add(n, r):
        M[n], M[n + "p"] = pct(r["zmiana_pct"]), pv(r["p_jednostronne"])
    E = {"okres": "po ETF"}
    add("HosiemPoETF", pick("price_source", wariant="cena poprawiona (praca)", **E))
    add("HosiemCalyOkres", pick("price_source", wariant="cena poprawiona (praca)", okres="2021–2026"))
    add("HosiemTest", pick("price_source", wariant="cena poprawiona (praca)", okres="test 2025–2026"))
    add("HosiemBinance", pick("price_source", wariant="Binance (wszystkie zmienne z ceny)", **E))
    add("HosiemYahooZBledami", pick("price_source", wariant="Yahoo z błędami (dawniej)", **E))
    add("HosiemPublikacje", pick("publication_lags", test="główny"))
    add("HosiemOsiemGodzin", pick("intraday_windows", test="główny"))
    add("HosiemPrawyOgon", pick("model_variants", czesc="prawy", test="główny"))
    add("HosiemOKX", pick("positioning_okx", test="główny H8"))
    add("HosiemGodziny", J("day_end_hours")["laczny"])
    M["BledneDniYahoo"] = str(sum(J("price_source")["bledne_dni"].values()))
    g = pd.read_csv(os.path.join("thesis", "raport", "rejestr_testow.csv"))
    M |= {"TestyGlowne": str(len(g)), "TestyIstotne": str(int(g["istotne_5pct"].sum())), "TestyPoBH": str(int(g["po_BH"].sum())), "TestyPoBY": str(int(g["po_BY"].sum()))}
    for n, q in {"HpiecP": "Niezgoda grup zmienia przejścia reżimów", "PlaceboP": "Placebo: przesunięte nastroje dają tyle samo", "KalshiP": "CPI wyższe od oczekiwań rynku Kalshi obniża cenę w 15 minut"}.items():
        s = g[g["pytanie"] == q]
        assert len(s) == 1, q
        M[n] = pv(float(s["p"].iloc[0]))
    assert all(re.fullmatch(r"[A-Za-z]+", k) for k in M)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        f.write("% Plik generowany: python -m src.summary.export_latex. Nie edytować ręcznie.\n" + "".join(f"\\newcommand{{\\{k}}}{{{v}}}\n" for k, v in M.items()))
    print(f"{len(M)} makr -> {OUT}")


if __name__ == "__main__":
    main()
