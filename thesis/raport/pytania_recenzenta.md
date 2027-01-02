# Trudne pytania recenzenta i odpowiedzi

Przygotowanie do obrony. Stan na 26.12.2026. Liczby pochodzą z `rejestr_testow.csv` i notebooków 03, 05, 07 i 12–17; po każdym przeliczeniu trzeba je sprawdzić. „Poprawa” oznacza niższą łączną stratę prognoz VaR i ES wobec modelu z samymi danymi rynkowymi (HAR + rynek), na jeden dzień, po wejściu ETF-ów (od 11.01.2024).

## O główny wynik

**1. Jak duży jest efekt i czy jest pewny?**
Poprawa wynosi 2,0% (p = 0,006), a na cenach wyłącznie z Binance 1,6% (p = 0,02). Typowy wariant analizy daje jednak tylko ok. 1,2%, a średnio dla różnych godzin końca doby 0,7% (p = 0,10). Efekt jest więc mały i zależy od ustawień. Bronimy tezy „nastroje i pozycje niosą trochę informacji o ryzyku spadku”, a nie „mamy lepszy model ryzyka”.

**2. Zrobiliście 97 testów głównych. Ile zostaje po poprawce na wielokrotne testowanie?**
Istotnych przy 5% jest 21. Po poprawce Benjaminiego-Hochberga zostają 4, po ostrzejszej Benjaminiego-Yekutielego 3. Główny test H8 poprawki nie przechodzi, choć jest tuż przy granicy (q ≈ 0,065). Przechodzą ją: wpływ publikacji CPI na zmienność, spadek ceny po jastrzębich danych, przewaga H8 nad EVT-GARCH i placebo dla H8 (prawdziwe nastroje są lepsze od przesuniętych w czasie). Tuż za granicą są też H5 (niezgoda grup a przejścia reżimów, q ≈ 0,061) i wynik na niekorzyść: H8 szkodzi w dniach stresu (q ≈ 0,061). Wszystkie testy, także nieudane, są w rejestrze i w `wyniki_negatywne.md`. Rejestr zamknęliśmy 1.01.2027, żeby nie szukać wyniku do skutku.

**2a. Skąd wiadomo, że wyniki negatywne nie biorą się z małej liczby danych?**
Policzyliśmy, jaką poprawę każdy z nich jeszcze dopuszcza. Z 45 negatywnych testów prognoz 27 wyklucza poprawę nawet o 1%, 12 kolejnych wyklucza poprawę o 2%, czyli taką jak w H8, a 6 niczego nie rozstrzyga. Ta sama analiza osłabia wynik główny: jeśli prawdziwy efekt to 1,2%, istotny wynik zawyża go średnio 1,6 raza.

**3. Poprawiliście dane w trakcie pracy. Czy nie po to, żeby wynik wyszedł?**
Nie. Błędy w cenach Yahoo (175 dni od 2018 r., prawie wszystkie sprzed 2023 r.) znaleźliśmy sami, porównując je z Binance i Coinbase, a reguła poprawiania nie korzysta z wyników modeli. Na danych z błędami efekt jest większy (2,3%), a nie mniejszy, więc poprawka go osłabiła. Przeliczyliśmy całość, a nie tylko H8. Trzeba jednak powiedzieć wprost: test na cenach z samej Binance przed poprawkami nie przeszedł (1,1%, p = 0,07), a po nich przeszedł (1,6%, p = 0,02). Podajemy oba wyniki. Test na żywo zostaje na niezmienionych cenach Yahoo, zgodnie z prerejestracją.

**4. Dlaczego efekt jest największy akurat o północy UTC?**
To jedno z głównych ograniczeń. Średnio dla 12 godzin końca doby poprawa wynosi 0,7% (p = 0,10), a dla doby nowojorskiej 0,6% (p = 0,11). Północ przyjęliśmy przed testami, bo tak publikowane są dane. Część różnicy bierze się ze źródła ceny: na samej Binance północ daje ok. 1,5%, a nie 2,0%. Sprawdziliśmy wszystkie 24 godziny. Sąsiednie godziny (23:00 i 1:00) i ranek (4:00–6:00) też dają od 1,0 do 1,4%, więc nie jest to igła o jednej godzinie, ale między 15:00 a 20:00 efekt prawie znika. Nie bierze się też z ruchu tuż po północy: bez pierwszej godziny doby zostaje 80% efektu. Różnica między północą a resztą godzin jest na granicy przypadku (p = 0,050). Najuczciwszą oceną jest więc średnia ze wszystkich godzin: −0,6% (p = 0,12). Zysk pochodzi z niewielu dni z dużymi spadkami, a wtedy przesunięcie granicy doby o dwie godziny potrafi go skasować.

**5. Czy to nie jest po prostu większa liczba parametrów?**
Nie. Ten sam model karmiony nastrojami przesuniętymi w czasie (500 prób) ani razu nie wypadł tak dobrze jak prawdziwy (p = 0,002), a typowo pogarszał prognozę o 0,6%.

**6. Ile wersji modelu sprawdziliście, zanim wybraliście tę?**
Policzyliśmy 2592 warianty analizy. Poprawę daje 92% z nich, ale typowa wynosi 1,2% (p = 0,052). Nasz wariant należy do najlepszych, więc jego wynik jest raczej zawyżony.

## O to, co niesie efekt

**7. Tytuł mówi o nastrojach. Czy pomagają nastroje z tekstów?**
W prognozie ryzyka nie: ton postów lekko ją pogarsza (+0,1 pkt proc.). Zysk niosą głównie premia Coinbase (−1,1) i proporcja pozycji długich do krótkich na Binance (−0,9). Są to ślady zachowań i pozycji, a nie treść wpisów.

**8. Czy premia Coinbase to naprawdę popyt instytucji z USA?**
Po wejściu ETF-ów to głównie kurs USDT do dolara: model z samym kursem w miejscu premii daje 1,9%, prawie tyle co pełny (2,0%). Nie nazywamy jej więc popytem instytucji. Przyczyny nie umiemy jednak wskazać: tyle samo daje model z kursem USDC (2,0%) i z premią oczyszczoną z kursu USDT (2,0%), a słabiej działa tylko kurs DAI (1,3%). To kilka blisko związanych miar tego samego: różnic cen dolara i Bitcoina między giełdami. Nie jest to przypadek, bo te same szeregi przesunięte w czasie tracą większość wkładu. Kurs USDT dodany jako osobny czynnik nie poprawia modelu istotnie (−0,4%, p = 0,17).

**9. Po co wieloryby, skoro nic nie wnoszą?**
Warstwa wielorybów jako całość daje 0,0 pkt proc., czyli nic. To też jest wynik: dane on-chain, często polecane w branży, nie poprawiają prognozy jednodniowego ryzyka. Pozycje największych traderów z Binance nie powtarzają się na OKX (p = 0,47).

**9a. Dlaczego ta sama miara działa na Binance, a na OKX nie?**
Bo mimo tej samej nazwy to nie jest ta sama wielkość. Binance liczy 20% największych kont i proporcja waha się tam od 0,7 do 2,7. OKX liczy 5% i proporcja stoi blisko 0,9. Na OKX podąża za ceną z ostatniego tygodnia (korelacja +0,46), na Binance nie (−0,11). Sygnał z Binance jest wolny: opóźniony o 3 dni działa prawie tak samo (−1,96% wobec −2,02%). Nie jest to więc artefakt jednego dnia. Skoro jednak zmienia się w skali tygodni, niezależnych epizodów jest mało i przypadku nie można wykluczyć. Bez tej miary H8 daje −1,4% (p = 0,03).

**9b. Czy H8 nie działa przed ETF-ami dlatego, że brakuje danych?**
Nie to jest głównym powodem. W panelu brakuje pozycji największych traderów przez 315 dni, prawie cały 2022 r., bo te pola w plikach Binance były puste. Jednak w dniach, w których ta miara była dostępna, H8 przed ETF-ami też przegrywa z samym rynkiem (+0,96%), a w 2021 r. przy pełnych danych o 2,34%. Nie wiemy tylko, jak wypadłby sam 2022 r. bez luki (`src/risk/positioning_gap.py`). Binance uzupełniło 21 z tych dni 22.12.2026, już po naszym pobraniu. Panelu nie zmieniamy, ale policzyliśmy H8 na nowych plikach: poprawa wynosi 1,9% zamiast 2,0% (`src/risk/binance_versions.py`).

**10. Czy rynek opcji nie wie już tego wszystkiego?**
W dużej części tak. Ryzyko odczytane z samych cen opcji daje równie dobrą prognozę, a wkład nastrojów ponad opcje jest mały i kruchy: −1,4% (p = 0,024), ale przed poprawieniem cen p = 0,058.

## O ogólność

**11. Dlaczego efekt znika na Ethereum i w innych modelach?**
Na Ethereum wynik to +1,0% (brak poprawy). Brakuje tam pięciu miar, m.in. wieku monet, a na tak okrojonym zestawie efekt znika także na Bitcoinie, więc ten test nie rozstrzyga. Na Solanie nastroje zmierzone na Bitcoinie dają −1,2% (p = 0,15), a własne nastroje SOL po starcie ETF-ów −1,3% (p = 0,04 po poprawce na dwa testy). Tego drugiego wyniku nie uznajemy za potwierdzenie, bo bez 5 najlepszych z 420 dni znika. W GAS, ES-CAViaR i lasach kwantylowych średnia zmiana to −0,2% (p = 0,12). Przekonujący efekt mamy więc dla jednej kryptowaluty i jednej klasy modeli. Nie twierdzimy, że jest ogólny.

**11c. Czy sygnał największych traderów działa na innych monetach?**
Nie. Sprawdziliśmy to na 132 monetach jednym testem, którego zasady i kod zamroziliśmy przed obliczeniem. Strata prognoz zmieniła się o +0,013% (p = 0,99). Gdyby spadki przy dużej niezgodzie były głębsze o ok. 8%, test wykryłby to z prawdopodobieństwem 84%. H8 opisujemy więc jako wynik dla Bitcoina po wejściu ETF-ów, a nie jako prawo rynku kryptowalut.

**11a. Inna praca nie znalazła zmiany po wejściu ETF-ów. Czy to nie przeczy Waszemu wynikowi?**
Nie, bo pyta o coś innego. Praca magisterska z Greenwich (2026) sprawdza, czy ton postów z r/Bitcoin wiąże się ze średnią zmiennością, i nie widzi zmiany po ETF-ach (p = 0,86; przy krótszym, 5-dniowym oknie zmiana jest: p = 0,045). U nas ton postów też nie poprawia prognozy. Zysk H8 niosą pozycje i różnice cen między giełdami, a dotyczy on ogona strat, a nie średniej zmienności. Zmienność z 7 dni ma tam ponadto 6 dni wspólnych ze swoją wartością z poprzedniego dnia (korelacja 0,90), więc dla sentymentu zostaje mało miejsca.

**11b. Czym różnicie się od Oliveiry, Feliksa i Rodrigues (2026)?**
To najbliższa nam praca: VaR i ES Bitcoina w latach 2024–2025 ze zmiennymi makro i on-chain, a w drugiej wersji także z indeksem Fear & Greed. Żaden ich model nie jest istotnie lepszy od GARCH, a autorzy przyznają, że 729 dni to mało. My dzielimy uczestników na grupy, mierzymy niezgodę między nimi i oceniamy dłuższy okres. W ich oknie i w ich funkcji straty nasz model odniesienia ma 0,0757, a ich najlepszy wariant 0,0772, więc nie porównujemy się ze słabym przeciwnikiem. To opis, a nie test, a my korzystamy z bogatszych danych (ceny 5-minutowe, opcje). Ich strata nie ocenia też poprawnie ES, dlatego w pracy używamy innej (`src/summary/published_check.py`).

**12. Kiedy model zawodzi?**
W dniach stresu, gdy zmienność z opcji jest wysoka (124 dni w ośmiu epizodach). Wtedy nastroje szkodzą: o 7,6 pkt, gdy stres wyznacza DVOL z tego samego dnia, i o 4,1 pkt, gdy bierzemy DVOL z dnia poprzedniego. Druga liczba lepiej opisuje to, co dało się wiedzieć z góry, i jest chwiejna, bo zależy od kilku epizodów. Nie pomagają też przy ryzyku wzrostów (+0,2%), w oknach 8-godzinnych (+0,6%) ani w horyzoncie 7 i 30 dni. Poza dniami stresu nie umiemy z góry wskazać, kiedy zawiedzie: żadna z 11 zmiennych znanych dzień wcześniej nie daje wzorca, który powtarza się przed ETF-ami i po nich.

**12a. Na czym właściwie polega przewaga?**
Po ETF-ach H8 ostrzegała mocniej niż sam rynek w 36 z 63 dni dużej straty (57%), a w zwykłe dni w 42%. Przed ETF-ami takiej trafności nie było (43% wobec 49%). W zwykłe dni bilans jest w obu okresach podobny (+0,6 i +0,7 pkt), a w dniach dużych strat zmienił się z −1,8 na +1,3 pkt. Wynik opiera się więc na kilkudziesięciu dniach i dlatego potrzebny jest test na żywo (notebook 16).

**13. Czy na tym da się zarobić?**
Nie pokazaliśmy tego. Nastroje nie przewidują kierunku ceny, a różnica w zysku skorygowanym o ryzyko jest nieodróżnialna od zera.

## O metodę i dane

**14. Czy nie ma przecieku z przyszłości?**
Panel odtworzony dla 16 losowych dni wyłącznie z danych znanych tego dnia dał te same wartości. Jeden przeciek znaleźliśmy: skala indeksu strachu sprzed 2021 r. była dopasowana na późniejszych danych. Bez niego wynik się nie zmienia (−1,9%, p = 0,01). Drugi: raporty CFTC po zamknięciach rządu USA wchodziły do panelu do 47 dni za wcześnie; panel jest już poprawiony. Z prawdziwymi datami publikacji wszystkich danych efekt zostaje (−2,5%, p = 0,004), podobnie po opóźnieniu wszystkich danych nastrojów o dzień (−1,6%, p = 0,03). Jest jeszcze jedna pułapka: Coin Metrics poprawia przepływy na giełdy do ok. 10 dni wstecz, a panel zna wartości ostateczne. Po opóźnieniu przepływów o 10 dni wynik zostaje (−2,2%, p = 0,009).

**15. Czy LLM nie „pamięta” historii Bitcoina?**
Pamięta. Pytany o ceny zna je do ok. kwietnia 2024 r., dlatego jego ocenę podajemy osobno przed tą datą i po niej. Na etykietach LLM nie opieramy głównego wyniku.

**16. Czy test na żywo rozstrzygnie sprawę?**
Raczej nie. Trwa od 23.12.2026 do 31.05.2027, czyli 160 dni, a jego moc to tylko 31% dla efektu 2,0% i 9% dla o połowę mniejszego. Jego wartość polega na tym, że reguła jest zapisana z góry, a prognoz nie da się zmienić po fakcie. Jeśli wyjdzie nieistotny, nie obali to H8, a jeśli istotny, będzie pojedynczym potwierdzeniem. Jeśli prawdziwa poprawa to 1,2%, na wykrycie jej z szansą 80% trzeba ok. 8 lat danych po ETF-ach, a mamy niecałe 3.

**17. Co jest najmocniejszym wynikiem pracy?**
Trzy rzeczy, od najpewniejszej. Bitcoin reaguje w ciągu 15 minut na dane makro z USA (H3): po danych wskazujących na wyższe stopy procentowe traci średnio 0,3% (p < 0,001); wynik przechodzi każdą poprawkę na liczbę testów. Drugi wynik to rzetelna granica: pokazujemy, jak mała część popularnych wskaźników nastrojów przetrwała uczciwy test. Trzeci to niezgoda między grupami, która zmienia prawdopodobieństwo przejścia między spokojnym a burzliwym reżimem (H5). Jest słabszy: p = 0,004 po kalibracji symulacją, q ≈ 0,061, czyli tuż za granicą poprawki, a poza próbą widać go tylko po wejściu ETF-ów.

**18. Skąd wiadomo, że w kodzie nie ma błędu?**
Trzy główne wyniki policzyliśmy drugi raz kodem napisanym od nowa, bez funkcji z projektu (`src/summary/independent_check.py`). Prognozy H8 zgadzają się w każdym z 2181 dni, a wyniki testów są takie same: H8 −2,02% (p = 0,006), H5 LR = 13,76, H3 −0,57% na 10 pb wzrostu rentowności. Samo powtórzenie nie sprawdza danych, więc te skontrolowaliśmy osobno (`src/summary/input_check.py`): wszystkie 17 miar nastrojów i zmienne rynkowe pobraliśmy ponownie, policzyliśmy od nowa z surowych plików albo porównaliśmy z innym dostawcą. Zgadza się 28 z 29 porównań i żadna miara nie wyprzedza swojej daty. Wyjątkiem są pozycje największych traderów: z surowymi plikami giełdy zgadzają się w pełni, ale niezależne porównanie obejmuje tylko 173 dni innego kontraktu.
