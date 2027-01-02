# Plan testu na wielu monetach: czy niezgoda dużych graczy i tłumu zapowiada głębokie spadki?

**Status: zatwierdzony 2.01.2027, przed uruchomieniem testu głównego.** Dane sprawdzono pod kątem kompletności. Prawdziwego sygnału nie zestawiono ze zwrotami żadnej z tych monet. Zmiany po zatwierdzeniu dopisujemy na końcu, z datą.

## 1. Po co ten test

W H8 dużą część poprawy prognoz na Bitcoinie dają pozycje największych traderów na Binance. Nie wiadomo, czy to ogólna prawidłowość, czy cecha Bitcoina w jednym okresie. Na samym Bitcoinie rozstrzygnięcie wymagałoby około 8 lat danych. Na wielu monetach można codziennie porównać monety ze sobą, więc ta sama liczba dni mówi znacznie więcej.

To osobne badanie. Rejestr 97 testów pozostaje zamknięty, a ten test będzie opisany obok niego jako jeden dodatkowy test na nowych danych.

## 2. Hipoteza

Im bardziej pozycje największych traderów odbiegają od pozycji wszystkich kont (w porównaniu z historią danej monety), tym głębszy jest dolny ogon jej jutrzejszego zwrotu, ponad to, co wynika ze zmienności monety i rynku.

## 3. Dane

- **Monety:** kontrakty USDT notowane na Binance 10.01.2022, czyli 137 symboli. Odpadają BTC, ETH i SOL (już badane) oraz BTCDOM i DEFI (indeksy). Zostają 132 monety. Lista jest w `src/market/positioning_panel.py`.
- **Monety wycofane zostają** w badaniu do ostatniego pełnego dnia notowań.
- **Symbol, który wrócił po przerwie dłuższej niż 48 godzin,** traktujemy jako nową monetę z nową historią. Przykład: ANT zniknął w maju 2024, a w listopadzie 2026 wrócił po cenie 11 razy wyższej.
- **Pozycje:** od 1.12.2022. W 2022 r. Binance prawie nie publikowała pozycji największych traderów, na żadnej ze sprawdzonych monet.
- **Ceny:** świece godzinowe kontraktów od 1.01.2022.
- **Ważny dzień** ma co najmniej 20 godzin z obrotem i 144 z 288 odczytów pozycji.

## 4. Sygnał

Przekształcenia są takie same jak w H8, niczego nie dobieramy na nowo:

1. Logarytm proporcji long/short największych traderów (ważonej pozycją) i wszystkich kont, średnia z 7 dni.
2. Z-score każdej z nich względem poprzednich 365 dni tej monety (co najmniej 120 dni).
3. Niezgoda = wartość bezwzględna różnicy obu z-score'ów.
4. Miejsce monety w kolejności danego dnia, od −0,5 (najmniejsza niezgoda) do 0,5 (największa). Brak sygnału albo mniej niż 30 monet w dniu oznacza 0, czyli prognozę bez sygnału.

## 5. Modele i ocena

- **Model odniesienia:** wspólny dla wszystkich monet. Zmienność na jutro zależy od zmienności monety i całego rynku z ostatniego dnia, tygodnia i miesiąca oraz od dzisiejszego zwrotu. VaR i ES (1%, 2,5%, 5%) to zmienność razy kwantyl standaryzowanych zwrotów.
- **Model rozszerzony:** ten sam model z miejscem monety w kolejności, w równaniu zmienności i w kwantylu. To ta sama postać co w H8.
- **Uczenie:** od 15.04.2023, rosnące okno, nowe oszacowanie co miesiąc.
- **Ocena:** 1.01.2024–31.12.2026.
- **Miara:** łączna strata FZ0 dla trzech poziomów, średnia po monetach w danym dniu. Powstaje jeden szereg dzienny, więc to, że monety chodzą razem, nie zawyża istotności.
- **Test główny, jeden:** Diebold-Mariano z błędem HAC, jednostronny.
- **Placebo:** 200 losowań, w których każda moneta dostaje sygnał innej monety.

## 6. Jak odczytamy wynik

| Werdykt | Warunek |
|---|---|
| **Potwierdzona** | p < 0,05, wynik lepszy niż co najmniej 95% placebo, a VaR 5% w górnej piątej części monet jest o co najmniej 5% głębszy niż w dolnej |
| **Potwierdzona, ale bez znaczenia praktycznego** | jak wyżej, lecz różnica VaR jest dodatnia i mniejsza niż 5% |
| **Odwrotny kierunek** | p i placebo spełnione, ale większa niezgoda oznacza płytszy ogon; hipoteza niepotwierdzona |
| **Odrzucona** | bez istotności, a dane wykluczają (jednostronnie, 95%) poprawę taką jak przy sztucznym efekcie c = 0,1 z punktu 7 |
| **Nierozstrzygnięta** | każdy inny przypadek |

Werdykt wylicza kod (`verdict` w `src/risk/coin_panel.py`). Tylko opisowo, bez p i bez wpływu na werdykt, podamy: osobne lata, sygnał ze znakiem (duzi minus tłum), 40 monet o największym obrocie i pozostałe oraz częstość przekroczeń VaR w skrajnych piątych częściach.

## 7. Czy test ma szansę coś wykryć

Policzone na prawdziwych cenach i **sztucznym** sygnale, w który wszczepiliśmy efekt o znanej sile (100 powtórzeń na wiersz; `data/processed/risk/coin_panel_power.json`). Prawdziwy sygnał nie był przy tym wczytywany.

| Siła efektu (c) | O ile głębsze są spadki w górnej piątej części monet niż w dolnej | Średnia zmiana straty | Szansa wykrycia |
|---|---|---|---|
| 0 | 0% | +0,003% | 0% (fałszywe alarmy) |
| 0,05 | ok. 4% | −0,010% | 19% |
| 0,1 | ok. 8% | −0,047% | 84% |
| 0,2 | ok. 17% | −0,191% | 100% |

- W ocenie jest 1096 dni i średnio 101 monet dziennie. Dane z okresu oceny mają 122 serie monet, z czego 31 urywa się przed końcem 2026 r.
- Zmiana straty wygląda na małą, bo rozszerzenie poprawia tylko ogon, a strata zależy głównie od zmienności. Dlatego w werdykcie liczy się różnica głębokości VaR, a nie sam procent.
- Test jest ostrożny: gdy efektu nie ma, prawie nigdy go nie ogłasza. Ceną jest słabe wykrywanie efektów około 4–5%. Brak istotności nie będzie więc dowodem, że tak małego efektu nie ma.

## 8. Kolejność i blokada

1. Dane są kompletne i sprawdzone (bez zestawiania sygnału ze zwrotami).
2. Plan zostaje zatwierdzony.
3. `python -m src.risk.coin_panel --freeze` zapisuje datę i sumy kontrolne planu oraz kodu. Ten plik warto od razu zacommitować.
4. `python -m src.risk.coin_panel --run` liczy test główny. Nie ruszy bez kroku 3 ani po zmianie planu lub kodu.

Jeśli w kodzie znajdzie się błąd po zamrożeniu, poprawkę, jej powód i oba wyniki opiszemy w sekcji „Zmiany”.

## 9. Ograniczenia znane z góry

- **Wyniki Bitcoina, Ethereum i Solany są już znane.** Na Ethereum H8 się nie powtórzyło, a na Solanie poprawa była słaba. Test jest nowy dla pozostałych monet, ale okres (2024–2026) pokrywa się z oceną H8.
- **Najgłośniejsze upadki z 2022 r.** (np. LUNA) są poza oceną, bo nie ma z tego czasu pozycji największych traderów.
- **Pozycje pochodzą z jednej giełdy**, a „największy trader” to według Binance 20% kont z największym depozytem. Nie wiemy, kto za nimi stoi ani czy zabezpiecza pozycję gdzie indziej.
- **Nowość pomysłu** opiera się na kilku wyszukiwaniach, nie na systematycznym przeglądzie.

## Zmiany

Brak.
