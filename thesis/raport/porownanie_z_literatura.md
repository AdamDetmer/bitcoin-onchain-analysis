# Co robili inni i gdzie jesteśmy my

Przegląd internetu, arXiv i GitHuba z 22.12.2026. To szybkie rozpoznanie, nie systematyczny przegląd (SLR) — „nie znaleźliśmy” nie znaczy „nie istnieje”. Kolumna „jak czytane” mówi, na ile można polegać na opisie przed zacytowaniem w pracy.

## Najbliższe naszemu tematowi

| Praca | Co zrobili | Co to znaczy dla nas | Jak czytane |
|---|---|---|---|
| Akarsu i Yilmaz (2024), *Economics and Business Review* 10(4), 189–213, [DOI 10.18559/ebr.2024.4.1683](https://doi.org/10.18559/ebr.2024.4.1683) | Niezgoda wewnątrz r/Bitcoin (odchylenie standardowe znaku sentymentu z VADER i TextBlob), ok. 5 mln komentarzy, 01.2019–06.2022. Niezgoda przed sesją wiąże się z zakresem dziennym BTC (0,0033; istotne na 1%), ale nie pozwala przewidzieć skrajnie ujemnych zwrotów. | Zgodne z nami: ich próba kończy się przed ETF-ami, a u nas w tym okresie warstwy też nie poprawiają VaR/ES. Efekt widać dopiero po 01.2024. Różnica: oni mierzą niezgodę w jednej grupie, my między grupami. | PDF, fragmenty: metoda, tabele 4–5, wnioski |
| Farzulla (2026), [arXiv 2602.07018](https://arxiv.org/abs/2602.07018) | Stawia hipotezę, że rozbieżność nastrojów detalu i instytucji zapowiada zmienność, ale pisze wprost: „we do not validate this hypothesis in the current work”. Bada skrajność indeksu Fear & Greed i spready. | Ktoś postawił prawie naszą hipotezę i zostawił ją bez testu. My ją testujemy na danych poza próbą (H4, H5, H8). Mocny argument za luką badawczą. | początek i koniec tekstu; środek ze streszczenia |
| Suman, Kapil i Kapil (2026), „Lower Risk, Clustered Losses”, [zbiór danych, DOI 10.17632/zfsbm2tnbk.1](https://data.mendeley.com/datasets/zfsbm2tnbk/1) | VaR i ES 95% i 99% dla BTC i ETH po ETF-ach: HS, normalny, t, GARCH-t-FHS, EVT, ES-CAViaR, GAS-1F. Bez nastrojów. | Ten sam okres i cel, gotowe prognozy na licencji CC BY 4.0 — możliwy zewnętrzny punkt odniesienia. Pliki trzeba pobrać ręcznie w przeglądarce. | tylko opis zbioru |

## Modele ryzyka

| Praca | Co zrobili | Co wzięliśmy | Jak czytane |
|---|---|---|---|
| Buse, Görgen i Schienle, [arXiv 2203.08224](https://arxiv.org/abs/2203.08224) | VaR 5% dla ponad 100 kryptowalut uogólnionymi lasami losowymi; według autorów lepsze od CAViaR i GARCH zwłaszcza w niespokojnych okresach. [Kod](https://github.com/KITmetricslab/crypto-VaR-predictions). | Las kwantylowy (własna, uproszczona implementacja) | początek tekstu; liczby ze streszczenia |
| Patton, Ziegel i Chen (2019), [arXiv 1707.05108](https://arxiv.org/abs/1707.05108) | Modele GAS dla VaR i ES uczone stratą FZ0 | GAS-1F | wynik wyszukiwania i znajomość metody |
| Taylor (2019), [PDF](https://users.ox.ac.uk/~mast0315/VaRESALD.pdf) | CAViaR z ES | ES-CAViaR ze zmiennością zrealizowaną | jw. |
| Gao, Ye i Guo (2022), *Finance Research Letters* 48, [link](https://www.sciencedirect.com/science/article/abs/pii/S1544612322001258) | CAViaR z reżimami, przejścia zależne od indeksu bańki; zmienna zewnętrzna poprawia VaR/ES 5% BTC | Nic nowego: nasz TVTP z rozrzutem działa podobnie | streszczenie |

Nie znaleźliśmy pracy, która dodaje nastroje do modeli CAViaR lub GAS dla ES Bitcoina.

## Zmienność i modele foundation

- **Brini (2026), [arXiv 2607.05291](https://arxiv.org/abs/2607.05291)** — 9 wariantów modeli foundation i 50 aktywów (bez krypto): jako klasa nie wygrywają z modelami ekonometrycznymi, a dostrajanie nie daje trwałej poprawy. To samo wyszło nam z Chronos-2. Pomaga im jednak średnia Log-HAR i małego modelu foundation; sprawdzamy to u siebie.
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
