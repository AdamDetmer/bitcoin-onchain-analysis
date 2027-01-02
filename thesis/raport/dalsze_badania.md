# Dalsze badania

Rejestr testów głównych został zamknięty 1.01.2027 na 97 pytaniach. Każdy kolejny test na tych samych danych zaostrzałby poprawkę dla wszystkich wyników i zwiększał ryzyko, że coś wyjdzie istotne przez przypadek. Pomysły, których nie sprawdziliśmy, są tutaj.

## 1. Czego H8 potrzebuje najbardziej: czasu

Przy rynku podobnym do tego po ETF-ach i jednym teście na poziomie 5% potrzeba:

| Prawdziwa poprawa prognoz | Dni, by wykryć ją z szansą 80% | Lata |
|---|---|---|
| 2,0% (wynik główny) | 1070 | 2,9 |
| 1,2% (typowy wariant, ostrożny szacunek) | 2972 | 8,1 |
| 1,0% | 4279 | 11,7 |

Po ETF-ach mamy 1076 dni. Dwa testy na żywo z zapisanymi wcześniej regułami (oceny po 31.05.2027 i po 31.12.2028) sprawdzą więc znak i wielkość efektu, ale raczej nie zamkną sprawy. Obliczenie: `src/summary/null_strength.py`.

## 2. Kandydaci do jednego testu na nowych danych

Kierunek efektu jest znany z góry, a dotychczasowe dane niczego nie rozstrzygnęły. Warto je sprawdzić raz, na danych po zamrożeniu (IV 2027), z regułą zapisaną przed obliczeniem.

| Kandydat | Dotychczasowy wynik |
|---|---|
| H8 na mocniejszym modelu bazowym, z ograniczonymi wagami | −1,1% w latach 2021–2026 (p = 0,07 po poprawce na 8 wariantów) |
| Ceny opcji poprawione o wiek monet i premię Coinbase | −1,4% po ETF-ach (p = 0,06) |
| Nastroje z Bitcoina a ryzyko Solany | −1,2% (p = 0,15) |
| Premia opcyjna w spokoju (DVOL o ponad 8 pkt nad zmiennością z 30 dni) a burza po 8–21 dniach | 34,8% wobec 22,3% dni bez premii; na Ethereum 37,8% wobec 23,5%. Opis bez testu, sygnał wybrany po obejrzeniu wyników (notebook 03, sekcja 6) |

### Projekt testu premii opcyjnej (niezatwierdzony, nieuruchomiony)

- **Pytanie:** czy po spokojnych dniach z premią powyżej 8 pkt burza przychodzi po 8–21 dniach częściej niż po pozostałych spokojnych dniach?
- **Definicje bez zmian:** premia to DVOL minus zmienność z 30 dni; burza to zmienność z 7 dni wyższa niż przez 80% ostatniego roku; przez pierwsze 7 dni nadal trwa spokój.
- **Test:** regresja burzy na premię i bieżące ryzyko, błędy Neweya-Westa (30 dni), dwustronnie, poziom 5%. Jeden raz, bez zmiany progu.
- **Dane:** Bitcoin od 22.12.2026. Ethereum tylko opisowo, bo jego premia idzie prawie równo z premią Bitcoina (korelacja 0,91).
- **Kiedy:** nie w tej pracy. W symulacji test wykrywa efekt tej wielkości w 29% przypadków po 2 latach i w 51% po 6 latach. Przy krótkich danych dodatkowo zbyt często się myli (13% fałszywych alarmów po 2 latach zamiast 5%).
- **Dlaczego nie inne monety:** prawie żadna nie ma własnych opcji. Użycie DVOL Bitcoina daje jeden wspólny sygnał, więc 100 monet nie zastępuje 100 niezależnych prób.
- **Szybsza droga:** ten sam test na akcjach, złocie i ropie, gdzie indeksy VIX, GVZ i OVX mają kilkanaście lub kilkadziesiąt lat historii. Odpowie na pytanie, czy to ogólna własność opcji, a nie czy działa na Bitcoinie.

Drugi trop: H8 traci przewagę, gdy opcje są drogie (różnica 3,1 pkt straty w latach 2021–2026). Bez 10 dni o największym wpływie znika, więc nie planujemy dla niego testu.

### Od jednej monety do wielu: sprawdzone, wynik negatywny

Na samym Bitcoinie nie rozstrzygniemy szybko ani H8, ani pytania, kiedy sygnał działa. Od 2024 r. Bitcoin miał 17 epizodów wysokiej zmienności, a 120 innych monet razem 1755, w tym 937 przy spokojnym Bitcoinie (w 119 różnych tygodniach; epizody monet często się pokrywają).

1. **Czy niezgoda dużych traderów i wszystkich kont zapowiada głębokie spadki na innych monetach?** 132 monety notowane od początku 2022 r., jeden test, zasady zamrożone przed wynikiem: `plan_testu_wielu_monet.md`. **Odpowiedź (2.01.2027): nie.** Strata prognoz zmieniła się o +0,013% (p = 0,99), a dane wykluczają efekt, który miałby znaczenie. Szczegóły: `wynik_testu_wielu_monet.md`. Nie wchodzi do rejestru 97 testów.
2. **Czy to się powtarza na nietkniętych danych?** 123 monety, które weszły na Binance między 01.2022 a 01.2024. **Nie robimy:** nie ma wyniku, który można by powtórzyć.
3. **Czy sygnał działa w spokoju, a zawodzi w burzy?** Opis na Bitcoinie (notebook 00, sekcja 8) to sugeruje, ale burz jest za mało. **Nie na innych monetach:** ten sygnał tam nie działa. Pozostaje czekać na nowe burze na Bitcoinie.
4. **Czy premia opcyjna Bitcoina zapowiada burze także na innych monetach?** Większość monet nie ma własnych opcji, więc sygnałem byłby DVOL Bitcoina. Pytanie ma sens tylko dla burz, które zaczęły się przy spokojnym Bitcoinie; na Ethereum różnica była tam mała (17,5% wobec 15,1%).
5. **Karta stanu rynku na bieżąco** w repozytorium prognoz.

**Szerokość stresu (sprawdzone opisowo 2.01.2027, bez testu).** Pytanie: czy burza na wielu altcoinach wyprzedza burzę na Bitcoinie? Odczyt według reguły zapisanej z góry: **nie wyprzedza** (`src/summary/stress_breadth.py`).

- Gdy ponad 20% altcoinów jest w stresie, a Bitcoin jest spokojny, burza na Bitcoinie zaczyna się po 3–7 dniach w 21,9% przypadków zamiast 9,7%. Przy podobnym ryzyku Bitcoina różnica maleje do 7,5 pkt, a dla burz po 8–21 dniach jest niepewna (2,8 pkt, zakres od −5,3 do 10,3).
- Prognozy to nie poprawia: po dodaniu szerokości stresu do modelu z DVOL błąd prognozy zmienności Bitcoina na 7 dni rośnie o 1,7%. Porównania z pełną H8 nie robiliśmy.
- Pytania, czy groźniejszy jest stres rozproszony, czy skupiony, nie da się tak rozstrzygnąć: szeroki stres jest z definicji rozproszony.
- Inny zestaw 123 monet nie byłby niezależnym sprawdzeniem, bo opisuje te same 31 burz Bitcoina.

Hybryda GARCH-LSTM może być późniejszym porównaniem. Nasz LSTM był słabszy od modelu liniowego, więc nie jest pilna. Cykli halvingowych nie testujemy: były tylko cztery halvingi.

## 3. Pytania, które wymagają nowych danych

| Pytanie | Czego brakuje |
|---|---|
| Czy ryzyko zapowiadają stare monety wysłane na giełdy, a nie wszystkie poruszone stare monety? | zapytania do pełnej historii blockchaina (BigQuery) |
| Czy za kursem stablecoinów stoi stres w DeFi (pula Curve 3pool, stopy pożyczek na Aave)? | danych z kontraktów na Ethereum |
| Czy opcje na ETF IBIT boją się spadków bardziej niż opcje na Deribit? | historii zmienności opcji IBIT; darmowego źródła nie znaleźliśmy |
| Czy skupienie opcji wokół jednej ceny wykonania zwiększa szansę dużego ruchu? | pozycji otwartych według ceny wykonania, dzień po dniu |
| Czy premia spółek trzymających Bitcoina mierzy nastroje inwestorów giełdowych? | liczby monet z raportów do SEC |
| Czy tłum spoza strefy angielskiej zachowuje się inaczej? | oceny tonu w innych językach i osobnego sprawdzenia modelu |
| Czy przewaga zleceń kupna nad zleceniami sprzedaży coś wnosi? | przeliczenia surowych plików Binance; inne cechy zleceń nic nie dały |

## 4. Co można dokończyć bez nowych testów

- **Ręczne etykiety ok. 500 postów** i ocena drugiej osoby. Pokażą, który model sentymentu czyta posty najlepiej i jakie błędy popełnia (ironia, slang, cytaty).
- **Porównanie z opublikowanymi prognozami VaR i ES** (zbiór w Mendeley). Pierwsze takie porównanie, z tabelami Oliveiry i in. (2026), jest w `porownanie_z_literatura.md`: nasz model odniesienia nie wypada słabo. Zbiór z Mendeley zawiera gotowe prognozy, więc pozwoli porównać je dzień po dniu.
- **Pełne przeliczenie od zera** w osobnym folderze, przed zamrożeniem danych.
- **Systematyczny przegląd literatury** i ewentualny artykuł o tym, co z popularnych wskaźników przetrwało uczciwy test.

## 5. Czego nie polecamy

- **Dokładania kolejnych miar do H8.** Sprawdziliśmy ich kilkanaście i prawie dla wszystkich dane wykluczają poprawę nawet o 1%.
- **Sztucznych kryzysów** sklejanych z fragmentów dawnych krachów. Powtarzają te same dni, więc nie dają nowej wiedzy.
- **Wybierania najlepszej wersji H8** na danych, na których już ją ocenialiśmy.
