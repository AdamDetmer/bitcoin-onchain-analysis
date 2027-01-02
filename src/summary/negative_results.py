"""Tabela wyników negatywnych do pracy (pomysł IV-49), składana z rejestru testów głównych.

Bierze z thesis/raport/rejestr_testow.csv każdy test główny z p >= 0,05 i dokłada jedno zdanie: co z tego wynika. Nowy negatywny wynik bez
takiego zdania jest wypisywany na ekranie jako brak, więc żaden nie zginie po cichu.

    python -m src.summary.test_registry && python -m src.summary.null_strength && python -m src.summary.negative_results
Wynik: thesis/raport/wyniki_negatywne.md
"""
import json
import os

import pandas as pd

OUT = os.path.join("thesis", "raport")
PCT = "%"
# pytanie: (jednostka efektu, co z tego wynika)
WHY = {
    "Ton postów przewiduje zwrot w 7 dni": ("", "Nastroje nie dają przewidywać kierunku ceny; ewentualny związek jest odwrotny i słaby."),
    "Cechy przepływu zleceń poprawiają prognozę zmienności": (PCT, "Średnia wielkość i liczba transakcji nie mówią nic ponad to, co jest już w cenach i obrocie."),
    "H8 z karą L1 w ogonie vs zwykła H8": (PCT, "Ograniczenie wag osłabia H8 po ETF-ach; pomaga tylko w dniach stresu."),
    "H8 na mocniejszej bazie, z karą L1 (wybrana z 8 wariantów), 2021-2026": (PCT, "Najlepszy wariant dostrojonej H8, ale wybrany po obejrzeniu wyników; po poprawce na 8 wariantów jest tuż za granicą. Kandydat do sprawdzenia na nowych danych."),
    "H8 + cztery sygnały naraz (rozjazd fundingu, górnicy, opłaty, cisza)": (PCT, "Dodatkowe sygnały tylko dokładają szumu; żaden osobno też nie pomaga."),
    "Nastroje lub niezgoda wpływają na zmienność (CCM)": ("", "Metoda nieliniowa nie znajduje wpływu żadnej z grup ani niezgody na zmienność."),
    "Nastrój tłumu zmienia prawdopodobieństwo przejścia reżimu": ("", "Sam nastrój nie zapowiada zmiany reżimu; robi to dopiero niezgoda między grupami (H5)."),
    "Związek grup z ryzykiem zmienił się po ETF-ach (30 dni)": ("", "Brak dowodu na trwałą zmianę w horyzoncie miesiąca."),
    "Przepływ informacji instytucje -> tłum wzrósł po ETF-ach": ("mbit", "Kierunek zgodny z hipotezą, ale dowód za słaby."),
    "Niepewność (VIX) zmienia przejścia reżimów": ("", "Reżimy Bitcoina nie zależą od niepewności na giełdzie."),
    "Makro poprawia prognozę zmienności (1 dzień)": (PCT, "Dane makro raczej pogarszają prognozę na jutro."),
    "Wszystkie 2592 warianty naraz (mediana)": (PCT, "Większość wariantów daje poprawę, ale wszystkie razem są na granicy istotności."),
    "Nastroje w modelach z literatury": (PCT, "Zysk nie przenosi się na GAS, ES-CAViaR i lasy kwantylowe."),
    "Powtórzenie na Ethereum": (PCT, "Efekt nie powtarza się na drugiej kryptowalucie."),
    "Pozycje traderów z ETH i COIN-M vs bez pozycji": (PCT, "Pozycje traderów nic nie wnoszą."),
    "Nastroje ponad rynek w samym ogonie": (PCT, "Gdy ogon może zależeć od samego rynku, dodatkowy zysk z niezgody jest tuż za granicą istotności."),
    "Nastroje ponad rynek opcji": (PCT, "Po uwzględnieniu opcji zysk maleje i jest na granicy istotności."),
    "Więcej miar z opcji (premia, struktura, butterfly)": (PCT, "Skośność i put/call wystarczają."),
    "Niezgoda wewnątrz tłumu": (PCT, "Liczy się niezgoda między grupami, nie między postami."),
    "Horyzonty 1, 7 i 30 dni razem": ("", "Efekt dotyczy tylko jednego dnia."),
    "GARCH-MIDAS z nastrojami": (PCT, "Wolno zmienna składowa zmienności nie korzysta z nastrojów."),
    "Samokorygujący się VaR (conformal)": (PCT, "Poprawia liczbę przekroczeń, ale nie samą prognozę."),
    "Test fluktuacji (stabilność w czasie)": ("", "Nie da się wskazać okresu, w którym H8 wygrywa ponad wszelką wątpliwość."),
    "Nastroje w modelach foundation": (PCT, "Chronos-2 i TimesFM nie korzystają z nastrojów."),
    "Napięcie: nietypowy układ grup": (PCT, "Sama nietypowość układu grup nie ostrzega przed ryzykiem."),
    "Ogon tylko z wieku monet i opcji": (PCT, "Prostszy model nie zastępuje pełnych warstw."),
    "H8 z bezpiecznikiem w stresie vs HAR + rynek, 2021-2026": (PCT, "Wyłączanie nastrojów w stresie pomaga za mało, by wygrać na całym okresie."),
    "Kombinacja H8 i HAR + rynek z uczeniem wag, 2021-2026": (PCT, "Uczenie wag nie jest lepsze od zwykłej średniej."),
    "Przewaga H8 inna w dni robocze niż w weekend": ("pkt %", "Efekt nie jest związany z godzinami pracy instytucji."),
    "Więcej przekroczeń VaR w dni wygasania opcji": ("", "Wygasanie opcji nie psuje prognoz."),
    "H8 w dobie nowojorskiej (koniec o 16:00)": (PCT, "Ważne ograniczenie: przy innym końcu doby efekt jest ok. trzy razy mniejszy."),
    "H8 na cenach z Binance": (PCT, "Ważne ograniczenie: część efektu brała się z błędów w cenach Yahoo; na cenach z giełdy zostaje około połowy."),
    "Strach i przekonanie o krachu z LLM zamiast nastrojów": (PCT, "Emocje odczytane z postów nie mówią nic o ryzyku; także bardziej szczegółowe pytania do LLM nie ratują tekstów."),
    "Wektory postów przewidują zmienność (7 dni)": (PCT, "W treści postów nie ma informacji o zmienności, którą pominęłaby zwykła skala nastroju."),
    "H8 w oknach 8-godzinnych": (PCT, "Nastroje nie pomagają w prognozie na kilka godzin."),
    "H8 średnio dla 12 godzin końca doby": (PCT, "Ważne ograniczenie: efekt zależy od godziny, istotny jest tylko o północy UTC."),
    "H8 lepsza w całym lewym ogonie (ogon-CRPS)": (PCT, "Kierunek ten sam, wynik tuż za granicą istotności."),
    "Samowzbudzające się straty (Hawkes-POT) vs HAR + rynek": (PCT, "Duże straty nie wywołują kolejnych ponad to, co wie prognoza zmienności."),
    "Ujemna gamma wyznacza dni przegranej H8": ("", "Pozycje dealerów opcji nie tłumaczą, kiedy H8 zawodzi."),
    "H8 + spread Corwina-Schultza": (PCT, "Płynność nic nie wnosi."),
    "H8 + spread Abdiego-Ranaldo": (PCT, "Płynność nic nie wnosi."),
    "H8 + Amihud": (PCT, "Płynność nic nie wnosi."),
    "H8 + bazis CME": (PCT, "Nic nie wnosi do ryzyka (zapowiada za to napływy do ETF-ów)."),
    "H8 + płynność netto Fed": (PCT, "Nic nie wnosi."),
    "H8 + premia ETF-ów": (PCT, "Nic nie wnosi."),
    "Ton Reddita ważony zaangażowaniem": (PCT, "Ważenie głosami nie poprawia tonu."),
    "Napływ nowicjuszy na Reddicie": (PCT, "Zysk za mały, by go odróżnić od przypadku."),
    "H8 + obrót na Solanie (memecoiny)": (PCT, "Aktywność memecoinów nic nie wnosi do ryzyka Bitcoina."),
    "Udział $BTC we wzmiankach na X zapowiada zmienność (7 dni)": ("", "W latach 2024–2026 uwaga na X nie ostrzega przed zmiennością; Wikipedia i Google w tych samych dniach też nie."),
    "Wikipedia wyprzedza wzmianki na X": ("", "Nie widać, by wyszukiwanie wyprzedzało dyskusję; pomocniczo kolejność jest odwrotna."),
    "H8 + dźwignia (otwarte pozycje do rezerw giełd)": (PCT, "Dźwignia rynku nie poprawia prognozy ryzyka ponad H8."),
    "H8 + otwarte pozycje do obrotu": (PCT, "Druga miara dźwigni też nic nie dodaje."),
    "H8 + koszt dźwigni (funding ponad SOFR)": (PCT, "Koszt dźwigni zapowiada zmienność w skali tygodnia, ale silnie pokrywa się z nastrojem tłumu (korelacja 0,77) i nie poprawia VaR na jutro."),
    "Dźwignia steruje przejściami reżimów": ("LR", "Poziom dźwigni nie zapowiada zmiany reżimu."),
    "Ceny opcji poprawione o CDD i premię Coinbase": (PCT, "Kierunek zgodny z hipotezą, wynik tuż za granicą istotności; warto sprawdzić na nowych danych."),
    "Alarm H8 dla zakupu opcji put": ("pkt % rocznie", "Lepsza prognoza ryzyka nie przekłada się na opłacalne zabezpieczenie: opcje kosztują więcej, niż dają."),
    "Nastroje z Bitcoina a ryzyko Solany": (PCT, "Znak właściwy i wynik lepszy niż dla nastrojów przesuniętych w czasie, ale za słaby wobec samego rynku."),
    "Model godzinowy zarabia po usunięciu błędów oceny": ("% na transakcję", "Wysoki Sharpe modeli godzinowych można uzyskać samymi błędami oceny; po ich usunięciu zysku nie ma."),
    "Memecoiny odciągają tłum od Bitcoina": ("", "Jest odwrotnie: ruch na memecoinach i liczba postów o Bitcoinie rosną razem."),
    "Zmienność odczytana z tekstów sprzed 2021 r. (na wzór NVIX)": ("", "Miara działa tylko w okresie nauki, więc ją odrzucamy."),
    "Płytszy rynek przed publikacją wzmacnia reakcję": ("", "Silniejszej reakcji w bessie nie tłumaczy płynność rynku."),
    "Pozycje największych traderów z OKX w miejsce Binance": (PCT, "Sygnał z Binance nie powtarza się na drugiej giełdzie."),
    "Niezgoda z pozycjami z OKX wyprzedza zmienność": ("", "To samo dla H4: bez pozycji z Binance niezgoda nie wyprzedza zmienności."),
    "Nastroje pomagają także przy ryzyku wzrostów (prawy ogon)": (PCT, "Efekt dotyczy tylko spadków."),
    "VaR i ES uczone razem, z wygaszaniem w stresie, 2021-2026": (PCT, "Szkoda w stresie znika, ale na całym okresie zysk jest za mały."),
    "Kurs USDT jako osobny czynnik": (PCT, "Rozdzielenie premii Coinbase i kursu USDT nic nie zmienia."),
    "Niezgoda skraca spokój w modelu skoków": ("", "H5 potwierdza się tylko w modelu MS-GARCH; model skoków ma za mało przejść (5)."),
    "Ton postów zapowiada punkt zmiany zmienności": ("", "H2 negatywna także przy innej definicji zmiany."),
    "Ton mediów zapowiada punkt zmiany zmienności": ("", "H2 negatywna także przy innej definicji zmiany."),
    "TimesFM 3.0 vs HAR + rynek + warstwy (1 dzień)": (PCT, "Duży model nie jest lepszy od prostej regresji."),
    "Przeciek przyszłości w modelu językowym (ChronoBERT)": ("", "Dobra wiadomość: nie widać, by model językowy znał przyszłość."),
    "Tematy narracji przewidują zmienność": ("", "Tematy postów idą za zmiennością, a nie przed nią."),
    "Udział postów pisanych przez AI od 2024 r. ponad 1%": ("% postów", "Dobra wiadomość: warstwa tłumu to nadal głównie ludzie, o ile detektor radzi sobie z nowszymi modelami."),
    "Ton Farcastera zapowiada zwrot w 7 dni": ("", "Także tłum krypto-natywny nie zna kierunku ceny."),
    "Liczba wpisów na Farcasterze zapowiada zmienność (7 dni)": ("", "Krótka próba po ETF-ach; uwaga na Farcasterze nic nie dodaje do rynku."),
    "Polymarket vs model (Brier)": (PCT, "Gracze i model trafiają tak samo dobrze."),
    "Treść wiadomości (LLM) zapowiada zwrot w 15 minut": (PCT, "Cena rusza się zgodnie z treścią przed wiadomością, a nie po niej."),
    "Przeciek w LLM: modele o różnych datach wiedzy": ("", "Test nie rozstrzyga: kontrola metody nie wyszła, bo małe modele nie znają cen sprzed swojej daty wiedzy."),
    "Drugi model oceniający sygnał trendu": ("pkt % rocznie", "Nastroje nie mówią, kiedy zaufać sygnałowi kupna."),
}
# rzeczy oceniane progiem ustalonym z góry, a nie jedną wartością p (szczegóły: notebooki 04 i 11)
OTHER = [
    ("Dostrojenie Chronos-2 na naszych danych", "poprawa ma się utrzymać po 2024 r.", "brak trwałej poprawy względem wersji bez dostrajania"),
    ("Własny model sentymentu, podejście 1 (StockTwits)", "lepszy na naszych korpusach", "StockTwits AUC 0,90 wobec 0,70, ale na własnych korpusach nie lepszy"),
    ("Własny model sentymentu, podejście 2 (uczony od LLM)", "lepszy na StockTwits i w większości korpusów", "AUC 0,765 wobec 0,701, lecz lepszy tylko w 1 z 4 korpusów; odrzucony"),
    ("Własny model sentymentu, podejście 3 (nauka na nieopisanych tekstach krypto, DAPT)", "lepszy na StockTwits i w większości korpusów", "AUC 0,773 wobec 0,701, lecz lepszy tylko w 1 z 4 korpusów; odrzucony"),
    ("Zmienność odczytana z tekstów (na wzór NVIX)", "odtwarza zmienność sprzed okresu nauki", "korelacja 0,22 przed okresem nauki i −0,44 po nim; miara odrzucona"),
]


def num(x: float, unit: str) -> str:
    return "–" if pd.isna(x) else f"{x:+.2f}".replace(".", ",").replace("-", "−") + (f"{'' if unit == '%' else ' '}{unit}" if unit else "")


def top(x: float | None) -> str:
    return "–" if x is None else ("żadna" if x == 0 else "poniżej 0,1%" if x < 0.1 else f"{x:.1f}%".replace(".", ","))


def main() -> None:
    R = pd.read_csv(os.path.join(OUT, "rejestr_testow.csv"))
    N = R[~R["istotne_5pct"]]
    S = json.load(open(os.path.join("data", "processed", "summary", "null_strength.json"), encoding="utf-8"))
    best, k = {t["pytanie"]: t["najwieksza_poprawa_pct"] for t in S["testy"]}, S["liczby"]
    L = ["# Wyniki negatywne", "",
         f"Pytania z testem ustalonym przed policzeniem, w których wynik nie jest istotny: **{len(N)} z {len(R)}** testów głównych. Po poprawce na liczbę testów "
         f"(Benjamini–Hochberg, 5%) istotnych zostaje {int(R['po_BH'].sum())}, a po ostrzejszej, ważnej przy dowolnej zależności testów (Benjamini–Yekutieli), {int(R['po_BY'].sum())}. Tabelę tworzy `src/summary/negative_results.py` z rejestru testów.", "",
         "Przy H8 efekt to zmiana straty prognozy VaR/ES; minus oznacza poprawę. „Nieistotny” nie znaczy „zerowy”, dlatego ostatnia kolumna liczbowa podaje największą poprawę, jakiej dane jeszcze nie wykluczają (jednostronna granica 95%).", "",
         f"W {S['w_procentach_straty']} testach efekt to zmiana straty prognozy w procentach. **{k['wyklucza 1%']} z nich wyklucza poprawę nawet o 1%**, {k['wyklucza 2%']} wyklucza poprawę o 2% (tyle daje H8), a {k['nie rozstrzyga']} niczego nie rozstrzyga, bo danych jest za mało. "
         "Granice policzono po obejrzeniu wyników, osobno dla każdego testu (`src/summary/null_strength.py`). Dotyczą sprawdzonego modelu: inna miara albo inny model mogłyby dać więcej.", ""]
    for h, g in N.groupby("hipoteza", sort=False):
        L += [f"## {h}", "", "| Pytanie | Efekt | p | Największa możliwa poprawa | Co z tego wynika |", "|---|---|---|---|---|"]
        for r in g.itertuples():
            u, w = WHY.get(r.pytanie, ("", "**DO UZUPEŁNIENIA**"))
            L.append(f"| {r.pytanie} | {num(r.efekt, u)} | {r.p:.2f}".replace(".", ",") + (" (na granicy)" if r.p < 0.1 else "") + f" | {top(best.get(r.pytanie))} | {w} |")
            if r.pytanie not in WHY:
                print("BRAK OPISU:", r.pytanie)
        L.append("")
    L += ["## Oceniane progiem, a nie wartością p", "", "| Próba | Warunek ustalony z góry | Wynik |", "|---|---|---|"] + [f"| {a} | {b} | {c} |" for a, b, c in OTHER]
    open(os.path.join(OUT, "wyniki_negatywne.md"), "w", encoding="utf-8").write("\n".join(L) + "\n")
    old = [q for q in WHY if q in set(R.loc[R["istotne_5pct"], "pytanie"])]
    print(f"{len(N)} wyników negatywnych zapisanych" + (f"; opisy bez użycia (wynik istotny): {old}" if old else ""))


if __name__ == "__main__":
    main()
