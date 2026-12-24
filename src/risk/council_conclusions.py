"""Tekst wniosków notebooka 12 - aktualizować po przeliczeniu."""

TEXT = """**W skrócie:** po wejściu ETF-ów zysk daje treść nastrojów, a nie sama konstrukcja modelu. Efekt jest jednak mały i zależy od klasy modelu.

1. **Fałszywy tłum przegrywa.** Po ETF-ach prawdziwe nastroje obniżają łączną stratę VaR–ES o 2,1%, a żaden z 500 fałszywych tłumów nie wypadł równie dobrze (p = 0,002, najniższe możliwe przy 500 próbach). Typowy fałszywy tłum pogarsza prognozę (mediana +0,7%): dodatkowe parametry bez treści szkodzą. W teście 2025–2026 p = 0,004, na całym okresie p = 0,014. Przed ETF-ami prawdziwe nastroje nie różnią się od fałszywych (p = 0,32).

2. **Nastroje działają przez kształt ogona, nie przez skalę.** Warstwy dodane tylko do prognozy zmienności nie odróżniają się od fałszywych w żadnym okresie (p od 0,32 do 0,73).

3. **Rada, która nie zna przyszłości, też korzysta z tłumu, ale to za mało, by wygrać.** W uczciwym porównaniu z kopiami bez nastrojów zyskuje 0,46% na całym okresie (p = 0,048) i 0,92% po ETF-ach (p = 0,013). Placebo potwierdza to dla rady z dwoma modelami nastrojów (po ETF-ach p = 0,004). Rada nie bije jednak samego HAR + rynek (+0,9%, nieistotne). Lepiej wybrać jeden dobry model niż mieszać go ze słabszymi.

4. **Samokorekta poprawia liczbę przekroczeń, nie stratę.** Odsetek przekroczeń zbliża się do celu, a łączna strata się nie poprawia (+0,4–0,7%, nieistotne).

5. **Ogon zależny od samego rynku nie wystarcza.** Dodanie nastrojów do ogona opartego na czterech zmiennych rynkowych daje po ETF-ach −2,0% (p jednostronne 0,028; dwustronne ok. 0,056, czyli na granicy).

6. **Efekt nie przenosi się na inne klasy modeli.** Nastroje dodane do GAS, ES-CAViaR i dwóch lasów zmieniają średnią prognozę po ETF-ach o −0,1% (p = 0,28). Pomagają tylko w GAS (−0,8%, p = 0,032 z korektą Romano-Wolfa), a zwykły las pogarszają (+0,8%). Las na standaryzowanych zwrotach bez nastrojów po ETF-ach nie różni się istotnie od modelu H8, a w latach 2021–2026 bije HAR + rynek o 1,5% (p = 0,015, bez korekty).

7. **Zysk nie znika bez żadnej z 17 miar, ale niektóre ważą dużo.** Po usunięciu jednej miary zostaje od −0,8% do −3,2%. Według zasady ustalonej z góry wynik zależy od dwóch miar: brak ruchu starych monet (CDD) albo premii Coinbase zabiera ponad połowę zysku. Bez pozycji największych traderów zostaje −1,2%: test Diebolda-Mariano daje p = 0,07, ale prawdziwe nastroje nadal biją fałszywe (placebo p = 0,028).

8. **Pracują nastroje trzech grup, nie sam wskaźnik niezgody.** Sam rozrzut daje −0,1%, a trzy indeksy bez rozrzutu −1,9%. Nazwa „ogon zależny od niezgody” jest więc myląca; lepsza: „ogon zależny od nastrojów grup”.

9. **Zysk pochodzi z niewielu dni.** Strata jest niższa w każdym z sześciu półroczy po ETF-ach, ale bez 10 najlepszych dni z 1075 zysk znika. Po usunięciu 10 najlepszych i 10 najgorszych zostaje −0,9%.

10. **Test na żywo ma małą moc.** Przy 160 dniach wykryje efekt historyczny z prawdopodobieństwem 28%, a o połowę mniejszy z 8%. Brak istotności nie obali H8.

**Co z tego wynika dla H8.** Obronić można tezę węższą: *po wejściu ETF-ów nastroje trzech grup niosą informację o kształcie ogona, którą wykorzystuje model z ogonem liniowo zależnym od nastrojów*. Nie można twierdzić, że nastroje poprawiają każdy model ryzyka ani że zawsze działały.

**Ograniczenia.** To analizy eksploracyjne, dodane po głównej ocenie H8, na tych samych danych. Placebo odpowiada na pytanie o zgodność dat w tej próbie, nie o przyszłość. Miara pozycji największych traderów istnieje dopiero od 2021 r., więc przesunięte szeregi mieszają okresy o różnym składzie warstwy wielorybów. Rozstrzygnie test w przód na prognozach zapisywanych codziennie."""
