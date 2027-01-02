# Co robili inni i gdzie jesteśmy my

Przegląd internetu, arXiv i GitHuba z 22.12.2026, uzupełniony 1.01.2027. To szybkie rozpoznanie, nie systematyczny przegląd (SLR) — „nie znaleźliśmy” nie znaczy „nie istnieje”. Kolumna „jak czytane” mówi, na ile można polegać na opisie przed zacytowaniem w pracy.

## Najbliższe naszemu tematowi

| Praca | Co zrobili | Co to znaczy dla nas | Jak czytane |
|---|---|---|---|
| **Oliveira, Felix i Rodrigues (2026)**, *Brazilian Review of Finance* 24, e202604, [DOI 10.12660/rbfin.v24n1.2026.97569](https://doi.org/10.12660/rbfin.v24n1.2026.97569), [dane i kod](https://github.com/lukmol/gamlss-btc-VaR) | VaR i ES 1% Bitcoina modelami GAMLSS, ocena na 729 dniach 2024–2025. Kandydaci: dane makro, hashrate, a w wersji od 2019 r. także Fear & Greed i funding. Żaden model nie jest istotnie lepszy od GARCH(1,1). | Najbliższa praca: ten sam cel i prawie to samo okno po ETF-ach. Nie dzieli uczestników na grupy i nie mierzy niezgody między nimi. Szczegóły i zastrzeżenia niżej. | cały tekst główny, tabele załącznika E i część skryptów |
| Akarsu i Yilmaz (2024), *Economics and Business Review* 10(4), 189–213, [DOI 10.18559/ebr.2024.4.1683](https://doi.org/10.18559/ebr.2024.4.1683) | Niezgoda wewnątrz r/Bitcoin (odchylenie standardowe znaku sentymentu z VADER i TextBlob), ok. 5 mln komentarzy, 01.2019–06.2022. Niezgoda przed sesją wiąże się z zakresem dziennym BTC (0,0033; istotne na 1%), ale nie pozwala przewidzieć skrajnie ujemnych zwrotów. | Zgodne z nami: ich próba kończy się przed ETF-ami, a u nas w tym okresie warstwy też nie poprawiają VaR/ES. Efekt widać dopiero po 01.2024. Różnica: oni mierzą niezgodę w jednej grupie, my między grupami. | PDF, fragmenty: metoda, tabele 4–5, wnioski |
| Farzulla (2026), [arXiv 2602.07018](https://arxiv.org/abs/2602.07018) | Stawia hipotezę, że rozbieżność nastrojów detalu i instytucji zapowiada zmienność, ale pisze wprost: „we do not validate this hypothesis in the current work”. Bada skrajność indeksu Fear & Greed i spready. | Ktoś postawił prawie naszą hipotezę i zostawił ją bez testu. My ją testujemy na danych poza próbą (H4, H5, H8). Mocny argument za luką badawczą. | początek i koniec tekstu; środek ze streszczenia |
| Suman, Kapil i Kapil (2026), „Lower Risk, Clustered Losses”, [zbiór danych, DOI 10.17632/zfsbm2tnbk.1](https://data.mendeley.com/datasets/zfsbm2tnbk/1) | VaR i ES 95% i 99% dla BTC i ETH po ETF-ach: HS, normalny, t, GARCH-t-FHS, EVT, ES-CAViaR, GAS-1F. Bez nastrojów. | Ten sam okres i cel, gotowe prognozy na licencji CC BY 4.0 — możliwy zewnętrzny punkt odniesienia. Pliki trzeba pobrać ręcznie w przeglądarce. | tylko opis zbioru |

## Uzupełnienie z 1.01.2027

### Oliveira, Felix i Rodrigues (2026): co dokładnie z niej wynika

- **Sentyment nie został po prostu odrzucony.** Streszczenie mówi, że procedura odrzuca zmienne makro, on-chain i sentyment. W analizie głównej sentymentu nie było jednak wśród kandydatów, bo dane zaczynają się w 2015 r. W wersji od 2019 r. indeks Fear & Greed wszedł do równania zmienności, a mimo to model nie pobił GARCH (p = 0,71).
- **W ich tabeli E5 dodanie Fear & Greed i fundingu obniża stratę w każdym z czterech rozkładów, które da się porównać** (o 0,5 do 2,8% wobec zestawu bez nich). To nasze odczytanie tabeli: autorzy nie testują tej różnicy, a ich strata ma wadę opisaną niżej.
- **Mają ten sam kłopot co my:** przy 2–10 przekroczeniach na 729 dni test nie ma mocy. Piszą o tym wprost.
- **Strata nazwana tam FZ0 nie ocenia ES poprawnie.** We wzorze 2 i w skryptach 09 i 10 ES wchodzi liniowo i tylko w dniach przekroczenia, więc najniższą stratę daje ES bliski zera. Sprawdziliśmy to symulacją ze znanym rozkładem (`src/summary/published_check.py`). Różnice są małe, ok. 1%, więc ranking dotyczy w praktyce VaR, a nie ES. W naszej pracy używamy FZ0 z Pattona, Ziegela i Chena (2019), które w tej samej symulacji jest najniższe dla prawdziwych wartości.

Nasze modele w ich oknie (1.01.2024–29.12.2025, VaR i ES 1%, ich funkcja straty; opis bez testu istotności):

| Model | Przekroczenia (oczekiwane 7,3) | Ich strata |
|---|---|---|
| ich model główny (GAMLSS-PE) | 2 | 0,0804 |
| ich GARCH(1,1) | 6 | 0,0811 |
| ich najlepszy ze wszystkich wariantów | 9 | 0,0772 |
| nasz GARCH-t | 2 | 0,0773 |
| nasz HAR | 3 | 0,0801 |
| nasz HAR + rynek | 2 | 0,0757 |
| nasz H8 | 1 | 0,0728 |

Nasz model odniesienia nie jest więc słaby na tle opublikowanych. Mamy jednak przewagę informacji (ceny 5-minutowe i zmienność z opcji), a oni używają danych dziennych. Jedno przekroczenie H8 zamiast siedmiu pokazuje też, że w tych dwóch latach prognoza 1% była zbyt ostrożna. Na całych latach 2021–2026 H8 ma 18 przekroczeń przy oczekiwanych 21,8.

Symulację historyczną z ich tabeli 3 odtworzyliśmy co do podanych cyfr (10 przekroczeń, strata 0,0812). Ich szeregi cen, Fear & Greed, fundingu, VIX, kursu dolara i hashrate'u zgadzają się z naszymi bez przesunięcia dat. Pochodzą w większości z tych samych źródeł, więc potwierdza to złożenie panelu, a nie same źródła.

### Prace studenckie z GitHuba (bez recenzji)

| Praca | Co wyszło | Co to znaczy dla nas | Jak czytane |
|---|---|---|---|
| [Greenwich, 2026](https://github.com/iamjay88/BUSI1783-Reddit-Bitcoin-Sentiment): ton r/Bitcoin (VADER) a zmienność przed ETF-ami i po nich, 2022–2025 | Związek nie zmienia się po ETF-ach w modelu głównym (p = 0,86), ale zmienia się przy oknie 5 dni (p = 0,045). Plik z podsumowaniem w repo mówi o osłabieniu związku; wygląda na starszą wersję. | Inne pytanie niż H8: średnia zmienność i ton jednej grupy, a nie ogon i niezgoda grup. Zmienność z 7 dni ma 6 dni wspólnych ze swoją wartością z dnia poprzedniego (korelacja 0,90), więc dla sentymentu zostaje mało miejsca. | opis, notebook z wynikami, dane |
| [WU Wiedeń, 2026](https://github.com/nbalint0424/crypto-tail-risk-bubbles): VaR i ES pięciu kryptowalut w bańkach i poza nimi | GARCH z rozkładem t ma stratę VaR niższą o 5–7% niż XGBoost; XGBoost zaniża ryzyko | Zgodne z nami: prostszy model wygrywa z uczeniem maszynowym | tylko opis |
| [Essex, 2026](https://github.com/b-zahra/msc-cryptosent-2026): tweety a tygodniowa zmienność, VADER i FinBERT | Sentyment nie daje istotnej poprawy w żadnym modelu | Zgodne z nami, ale próba to tylko 53 tygodnie | opis i streszczenie metody |

Przy okazji porównaliśmy dane z Greenwich z naszymi: dzienna liczba postów z r/Bitcoin jest prawie identyczna (korelacja 0,9998), czyli nasze pobranie jest kompletne. Ton dzienny z VADER i z naszego modelu koreluje umiarkowanie (0,42; u nas liczony z trzech forów), więc wybór modelu sentymentu ma znaczenie.

## Modele ryzyka

| Praca | Co zrobili | Co wzięliśmy | Jak czytane |
|---|---|---|---|
| Buse, Görgen i Schienle, [arXiv 2203.08224](https://arxiv.org/abs/2203.08224) | VaR 5% dla ponad 100 kryptowalut uogólnionymi lasami losowymi; według autorów lepsze od CAViaR i GARCH zwłaszcza w niespokojnych okresach. [Kod](https://github.com/KITmetricslab/crypto-VaR-predictions). | Las kwantylowy (własna, uproszczona implementacja) | początek tekstu; liczby ze streszczenia |
| Patton, Ziegel i Chen (2019), [arXiv 1707.05108](https://arxiv.org/abs/1707.05108) | Modele GAS dla VaR i ES uczone stratą FZ0 | GAS-1F | wynik wyszukiwania i znajomość metody |
| Taylor (2019), [PDF](https://users.ox.ac.uk/~mast0315/VaRESALD.pdf) | CAViaR z ES | ES-CAViaR ze zmiennością zrealizowaną | jw. |
| Gao, Ye i Guo (2022), *Finance Research Letters* 48, [link](https://www.sciencedirect.com/science/article/abs/pii/S1544612322001258) | CAViaR z reżimami, przejścia zależne od indeksu bańki; zmienna zewnętrzna poprawia VaR/ES 5% BTC | Nic nowego: nasz TVTP z rozrzutem działa podobnie | streszczenie |

Nie znaleźliśmy pracy, która dodaje nastroje do modeli CAViaR lub GAS dla ES Bitcoina.

## Dlaczego ryzyko, a nie cena (dodane 2.01.2027)

| Praca | Co zrobili | Co to znaczy dla nas | Jak czytane |
|---|---|---|---|
| Wafi, El-Halaby i Aboul-Dahab (2026), *Digital Finance* 8(4), 63, [DOI](https://doi.org/10.1007/s42521-026-00229-9) | Dzienna zmienność BTC 02.2018–07.2025: GARCH, LSTM i hybrydy na trzech zestawach danych. W spokoju najlepszy LSTM, ale bez istotnej różnicy od TGARCH; w każdym z trzech kryzysów wygrywa inna hybryda, zawsze z sentymentem. | Też ostrzegają przed średnią z całego okresu. Różnica: oni oceniają zmienność i wybierają kryzysy po fakcie, my oceniamy VaR i ES, a burzę rozpoznajemy z danych znanych wcześniej. U nas nastroje pomagają raczej w spokoju. | streszczenie |
| Hoang i Baur (2020), *Journal of Futures Markets* 40(10), [DOI](https://doi.org/10.1002/fut.22144) | Zmienność implikowana z opcji Deribit; połączona z modelami daje najlepsze prognozy w każdym horyzoncie. | Zgodne z nami: opcje (DVOL) wnoszą najwięcej. | streszczenie |
| Trucíos i Taylor (2023), *Journal of Forecasting* 42(4), [DOI](https://doi.org/10.1002/for.2929) | Porównanie metod VaR i ES dla BTC i ETH. Dla BTC żadna nie wygrywa ze wszystkimi, a łączenie prognoz nie pomaga. | Usprawiedliwia prosty model odniesienia. | streszczenie |
| Wei i in. (2023), *International Journal of Finance & Economics* 29(4), [DOI](https://doi.org/10.1002/ijfe.2863) | 7846 reguł technicznych i 59 czynników na 12 kryptowalutach z kontrolą liczby prób; zostają dwa wskaźniki. | Uzasadnia pytanie o ryzyko zamiast o kierunek ceny i naszą poprawkę na liczbę testów. | streszczenie i początek |

## „Kruchość spokoju” w modelu MS-GARCH (dodane 2.01.2027)

Moroke i Metsileng (2026), *Mathematics* 14(18), 3428, [link](https://www.mdpi.com/2227-7390/14/18/3428). Dwureżimowy MS-GARCH na dziennych zwrotach pięciu kryptowalut, 01.2017–03.2026. Przeczytane częściowo (bez sekcji 5); przed cytowaniem przeczytać całość.

| | Oni (Bitcoin) | My (notebook 03) |
|---|---|---|
| udział reżimu o wyższej zmienności | 77% (prawdopodobieństwo stacjonarne, estymacja bez ograniczeń) | 68% dni (MS(2)-GARCH-t, od 09.2014) |
| trwałość spokoju | połowa okresów krótsza niż 0,5 dnia; z ograniczeniem parametrów 1,2 dnia | średnio ok. 43 dni; w modelu tygodniowym ok. 18 tygodni |

- **Co się zgadza:** w modelu dziennym reżim o wyższej zmienności przeważa. Zależy to jednak od definicji: w naszym modelu tygodniowym burza to 44% tygodni.
- **Co się nie zgadza:** trwałość spokoju. „Spokój” krótszy niż jeden dzień na danych dziennych to raczej pojedyncze ciche dni niż okres spokoju.
- **Zastrzeżenia do pracy:** streszczenie podaje dla reżimu burzliwego 25–44%, a tabela 3 dla Bitcoina 77%. Zmienność zrealizowaną mierzono kwadratem dziennego zwrotu, bez danych śróddziennych.
- **Nie pisać** na tej podstawie, że „spokój na Bitcoinie jest rzadszy niż burza”. Wynik zależy od modelu, okresu i definicji.
- **Zdanie do pracy (dopiero po przeczytaniu całości):** „Moroke i Metsileng (2026) opisują kruchość okresów spokoju na rynku kryptowalut. W niniejszej pracy reżim o wyższej zmienności obejmuje 68% dni w modelu dziennym, a w modelu tygodniowym 44% tygodni, co pokazuje, że wniosek o przewadze jednego ze stanów zależy od przyjętego modelu i częstotliwości danych.” O niespójności liczb w tej pracy pisać tylko wtedy, gdy potwierdzi ją pełna lektura.

## Zmienność i modele foundation

- **Brini (2026), [arXiv 2607.05291](https://arxiv.org/abs/2607.05291)** — 9 wariantów modeli foundation i 50 aktywów (bez krypto): jako klasa nie wygrywają z modelami ekonometrycznymi, a dostrajanie nie daje trwałej poprawy. To samo wyszło nam z Chronos-2. Pomaga im jednak średnia Log-HAR i małego modelu foundation; sprawdzamy to u siebie.
- **Zeri (listopad 2026), [modele foundation a zmienność BTC i ETH](https://tommasozeri.github.io/research/foundation-models-crypto-realized-volatility/), [kod i dane](https://github.com/tommasozeri/Crypto-Time-Series-Foundation-Models)** (praca robocza bez recenzji; czytane źródło tekstu, część tabel) — najbliższy odpowiednik naszego turnieju: Chronos-2, TimesFM 3 i dwa modele Timestral kontra HAR, ceny 5-minutowe z Binance, 2024–2026.
  - Bez uwzględnienia dni tygodnia modele foundation pozornie biją HAR nawet o 35%. U nas było tak samo z Chronos-2 (ok. 20%), dlatego HAR zna u nas dzień tygodnia.
  - Same modele przegrywają z HAR na 22 dni o 14–26%. U nas Chronos-2 i TimesFM też przegrywają na 30 dni z modelem liniowym z tymi samymi zmiennymi.
  - W danych dziennych żadna dodatkowa zmienna nie pomaga tam systematycznie. W danych godzinowych pomaga tylko zmienność implikowana, ale Chronos-2 zyskuje tyle samo na losowym szeregu. Autor zaleca taką kontrolę każdemu, kto dodaje zmienne do modeli foundation. Nasza (`src/forecast/chronos_placebo.py`, 2.01.2027): w danych dziennych przy 1 i 7 dniach prawdziwe zmienne są lepsze od wszystkich 40 zestawów placebo, a przy 30 dniach nie pomagają.
  - Kalendarz zmienności z naszych cen daje w jego oknie te same liczby: wariancja w weekend to 41% tej z dni roboczych, najspokojniej jest o 5:00 UTC, a najbardziej nerwowo o 14:00 (`src/summary/published_check.py`).
- **Zeri (październik 2026), [zmienność BTC w oknach 30-minutowych](https://github.com/tommasozeri/Forecasting-High-Frequency-Bitcoin-Volatility-Neural-Networks)** (praca robocza bez recenzji; czytane streszczenie, dyskusja i ograniczenia) — 13 zmiennych on-chain z bieżącego dnia pogorszyło błąd każdego modelu o 0,7–7,9%, a dzienne nie miały wpływu. Zgodne z naszym wynikiem, że warstwa wielorybów nic nie wnosi. Autor nie badał przepływów na giełdy ani dłuższych horyzontów, a test obejmuje tylko cztery miesiące.
- **[ayoubguenbib/btc-volatility-forecasting](https://github.com/ayoubguenbib/btc-volatility-forecasting) i [samuel-melancon/btc-volatility-forecasting](https://github.com/samuel-melancon/btc-volatility-forecasting)** (projekty z GitHuba, bez recenzji; tylko opis z wyszukiwarki) — zysk dają zmienne, nie klasa modelu: liniowy HAR z tymi samymi zmiennymi dorównuje ML. U nas podobnie.

## Własny model sentymentu

- **Deng i in. (2022), [arXiv 2212.11311](https://arxiv.org/abs/2212.11311)** — duży model językowy etykietuje posty z Reddita, mały uczy się na miękkich etykietach. To ten sam pomysł co nasza destylacja Qwen3 → RoBERTa (`src/sentiment/distill.py`), więc mamy na co się powołać.
- **[arXiv 2502.14897](https://arxiv.org/abs/2502.14897)** — etykiety z ruchu ceny zamiast z opinii ludzi. Nie używamy: taki „sentyment” z definicji zawiera cenę i zepsułby H1–H3.

## Co z tego wypróbowaliśmy (22.12.2026)

Zasady zapisane w kodzie przed uruchomieniem. Prognozy poza próbą 2021–2026, uczenie co miesiąc, łączna strata VaR/ES z trzech poziomów (ujemna zmiana = lepiej), 1074–1075 dni po ETF-ach. To analizy eksploracyjne, dodane po głównej ocenie H8.

**1. Czy nastroje pomagają także w modelach innych autorów?** (`src/risk/literature.py`) — **test główny negatywny.**

| Nastroje dodane do… | Zmiana straty po ETF-ach | p jednostronne (dla par z korektą Romano-Wolfa) |
|---|---|---|
| średniej czterech modeli (test główny) | −0,12% | 0,28 |
| GAS-1F | −0,77% | 0,032 |
| ES-CAViaR z RV | −0,03% | 0,88 |
| lasu na standaryzowanych zwrotach | +0,24% | 0,94 |
| lasu kwantylowego | +0,77% | 1,00 (pogorszenie: t = 4,7) |

Trzy z czterech modeli (GAS, ES-CAViaR, zwykły las) są po ETF-ach istotnie gorsze od HAR + rynek (+5,7% do +9,2%). Wyjątkiem jest las na standaryzowanych zwrotach: −1,5% na całym okresie (p dwustronne 0,015, bez korekty na liczbę porównań), po ETF-ach −1,4% (p 0,12), i to **bez nastrojów**.

> **Uwaga (24.12.2026):** liczby w tym pliku są sprzed poprawienia cen Yahoo i dat raportów CFTC. Po przeliczeniu test z punktu 2 już nie przechodzi (−1,7%, p = 0,055), a nastroje w czterech modelach z literatury dają średnio −0,2% (p = 0,12). Aktualne tabele: notebook 12.

**2. Czy w H8 wystarczyłby ogon zależny od samego rynku?** (`src/risk/tail_control.py`) — **test główny na korzyść nastrojów, ale na granicy.** Dodanie nastrojów do ogona opartego na czterech zmiennych rynkowych: −1,97% po ETF-ach (p jednostronne 0,028; dwustronne ok. 0,056). Sam ogon z rynku nie poprawia HAR + rynek (+1,0%, n.i.). Zastrzeżenia: przed ETF-ami te same nastroje pogarszają wynik (+1,7%), na całym okresie zmiana wynosi 0, a model H8 po ETF-ach nie różni się istotnie od lasu bez nastrojów (−0,7%, p 0,22).

**3. Czy pomaga średnia HAR i modelu foundation?** — tak dla samego HAR (QLIKE −5% do −16%; p dwustronne 0,01–0,06), nie dla HAR + rynek (−2,3% do +2,2%, wszystkie n.i.). Chronos-2 wnosi to, co i tak jest w zmiennych rynkowych.

**Wniosek dla H8:** zysk z nastrojów po ETF-ach jest związany z konkretną konstrukcją modelu (liniowy ogon na skali HAR), a nie widoczny w każdej klasie modeli. Tak trzeba go opisać w pracy.
