"""Interaktywna mapa wszystkich testów głównych (trzecia lista pomysłów, pkt 41): jedna strona HTML bez internetu, na obronę i dla promotora.

Dane pochodzą wyłącznie z thesis/raport/rejestr_testow.csv, a opisy wyników nieistotnych z src.summary.negative_results (ta sama treść co w tabeli
wyników negatywnych). Opisy wyników istotnych są niżej. Skrypt zgłasza błąd, gdy test nie ma opisu, więc strona nie może po cichu pominąć żadnego.

Uruchomienie z katalogu głównego repo (po src.summary.test_registry):
    python -m src.summary.test_map
Wynik: thesis/raport/mapa_testow.html
"""
import json
import os

import pandas as pd

from src.summary.negative_results import WHY

HERE, RAP = os.path.dirname(os.path.abspath(__file__)), os.path.join("thesis", "raport")
PCT = "%"
GROUPS = {"H1": "tekst a zwroty", "H2": "uwaga i nastrój a zmienność", "H3": "reakcja na wydarzenia", "H4": "niezgoda a zmienność", "H5": "niezgoda a reżimy", "H6": "zmiana po ETF-ach", "H7": "związek z makro",
          "H8": "prognoza ryzyka (główna)", "Kierunek": "zarabianie na kierunku", "Tekst": "modele językowe i treść", "Zmienność": "porównanie prognoz"}
# wyniki istotne przy 5%: (jednostka, co znaczy, wymowa: plus = za hipotezą, minus = ograniczenie)
SIG = {
    "Publikacja CPI zwiększa zmienność (vs placebo)": ("", "Najmocniejszy wynik pracy: w dni publikacji inflacji w USA rynek rusza się dużo mocniej niż o tej samej godzinie w zwykłe dni.", "plus"),
    "Jastrzębie dane obniżają cenę w 15 minut": ("% w 15 minut", "Dane zapowiadające wyższe stopy procentowe obniżają cenę w ciągu kwadransa.", "plus"),
    "CPI wyższe od oczekiwań rynku Kalshi obniża cenę w 15 minut": ("% w 15 minut", "To samo przy zaskoczeniu mierzonym oczekiwaniami graczy, na znacznie mniejszej próbie.", "plus"),
    "Niezgoda grup wyprzedza zmienność w 30 dni": ("", "Gdy grupy się nie zgadzają, w następnym miesiącu zmienność jest wyższa. Wynik zależy od jednej miary z jednej giełdy.", "plus"),
    "Niezgoda grup zmienia przejścia reżimów": ("", "Niezgoda skraca okresy spokoju. Wartość p po kalibracji symulacją.", "plus"),
    "Bazis CME zapowiada napływy do ETF-ów": ("", "Droższe kontrakty terminowe na CME poprzedzają większe napływy do ETF-ów.", "plus"),
    "Nastroje i niezgoda poprawiają VaR/ES po ETF-ach (test główny)": (PCT, "Test główny pracy. Strata modelu ryzyka maleje o 2%, ale wynik nie przechodzi poprawki na liczbę testów.", "plus"),
    "Placebo: przesunięte nastroje dają tyle samo": (PCT, "Te same nastroje przesunięte w czasie prawie nigdy nie dają takiej poprawy, więc liczy się moment, a nie sama liczba zmiennych.", "plus"),
    "Rada ekspertów z tłumem": (PCT, "Łączenie prognoz z nastrojem tłumu wypada nieco lepiej niż z kopiami innych modeli.", "plus"),
    "Nastroje ponad rynek opcji": (PCT, "Nastroje dodają trochę do ryzyka odczytanego z cen opcji. Przed poprawieniem cen p wynosiło 0,058, więc wynik jest kruchy.", "plus"),
    "Silniejszy model bazowy": (PCT, "Przewaga zostaje także wobec mocniejszego modelu odniesienia.", "plus"),
    "Bez dni przetasowań monet na giełdach": (PCT, "Efektu nie tworzą techniczne przenosiny monet między portfelami giełd.", "plus"),
    "Premia Coinbase bez kursu USDT": (PCT, "Przewaga H8 zostaje, gdy z premii Coinbase usuniemy kurs USDT.", "plus"),
    "H8 vs EVT-GARCH": (PCT, "H8 wyraźnie wygrywa z popularnym modelem skrajnych strat. To porównanie z innym modelem, a nie dowód, że pomagają nastroje.", "plus"),
    "H8 szkodzi w stresie (losowanie epizodów)": ("pkt %", "Ważne ograniczenie: w dniach skrajnej zmienności model z nastrojami jest istotnie gorszy.", "minus"),
    "H8 bez kalibracji DVOL na późniejszych danych": (PCT, "Efekt nie bierze się z zajrzenia w przyszłość przy odtwarzaniu indeksu strachu.", "plus"),
    "H8 na cenach z Binance": (PCT, "Efekt zostaje na innym źródle cen, ale jest mniejszy. Pierwsze podejście, przed poprawkami danych, nie przeszło (p = 0,07).", "plus"),
    "H8 z prawdziwymi datami publikacji danych": (PCT, "Efekt zostaje, gdy każda dana wchodzi do modelu dopiero w dniu publikacji.", "plus"),
    "H8 lepsza w całym lewym ogonie (ogon-CRPS)": (PCT, "Poprawa dotyczy całego lewego ogona, a nie tylko wybranych progów.", "plus"),
    "Ogon z monet starszych niż 2 lata": (PCT, "Model z samymi starymi monetami w miejscu wieku monet działa podobnie.", "plus"),
    "H8 na Solanie z własnymi nastrojami": (PCT, "Na Solanie efekt jest słaby: bez 5 najlepszych dni znika.", "plus"),
}


def main() -> None:
    d = pd.read_csv(os.path.join(RAP, "rejestr_testow.csv"))
    rows = []
    for r in d.itertuples():
        src = SIG if r.istotne_5pct else WHY
        if r.pytanie not in src:
            raise SystemExit(f"Brak opisu testu: {r.pytanie!r} ({'istotny' if r.istotne_5pct else 'nieistotny'}) - uzupełnij {'SIG' if r.istotne_5pct else 'src.summary.negative_results'}")
        unit, note, *mood = src[r.pytanie]
        rows.append({"h": r.hipoteza, "q": r.pytanie, "s": int(r.strony), "e": None if pd.isna(r.efekt) else round(float(r.efekt), 3), "u": unit, "p": float(r.p), "bh": float(r.q_BH), "by": float(r.q_BY),
                     "k": 3 if r.po_BY else 2 if r.po_BH else 1 if r.istotne_5pct else 0, "m": mood[0] if mood else "", "n": note})
    unused = set(SIG) - set(d.loc[d["istotne_5pct"], "pytanie"])
    if unused:
        raise SystemExit(f"Opisy testów, które nie są już istotne: {sorted(unused)}")
    js = lambda x: json.dumps(x, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    html = open(os.path.join(HERE, "test_map.html"), encoding="utf-8").read().replace("__DATA__", js(rows)).replace("__GROUPS__", js(GROUPS)).replace("__N__", str(len(rows))).replace("__X__", str(round(0.05 * len(rows))))
    with open(os.path.join(RAP, "mapa_testow.html"), "w", encoding="utf-8", newline="\n") as f:
        f.write(html)
    k = pd.Series([r["k"] for r in rows])
    print(f"Zapisano {RAP}/mapa_testow.html: {len(rows)} testów, p < 0,05: {(k > 0).sum()}, po BH: {(k > 1).sum()}, po BY: {(k > 2).sum()}")


if __name__ == "__main__":
    main()
