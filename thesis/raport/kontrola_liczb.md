# Kontrola liczb w tekstach

Plik tworzy `python -m src.summary.number_check`. Zasady są opisane na początku skryptu, a źródło każdej liczby w `mapa_kontroli_liczb.csv`.

Sprawdzono **1129** liczb: zgodne **1129**, niezgodne **0**. Bez źródła: **118**.

| Plik | Zgodne | Niezgodne | Bez źródła | Opisowe (niesprawdzane) |
|---|---:|---:|---:|---:|
| src/risk/conclusions.py | 61 | 0 | 15 | 77 |
| src/regimes/conclusions.py | 58 | 0 | 3 | 75 |
| src/divergence/conclusions.py | 36 | 0 | 4 | 56 |
| src/etf/conclusions.py | 43 | 0 | 6 | 52 |
| src/forecast/conclusions.py | 62 | 0 | 14 | 94 |
| src/macro/conclusions.py | 57 | 0 | 5 | 56 |
| src/textinfo/conclusions.py | 48 | 0 | 6 | 53 |
| src/llm/conclusions.py | 59 | 0 | 6 | 58 |
| src/text/bots_conclusions.py | 26 | 0 | 3 | 26 |
| src/risk/council_conclusions.py | 41 | 0 | 1 | 25 |
| src/risk/robust_conclusions.py | 64 | 0 | 8 | 56 |
| src/risk/extra_conclusions.py | 12 | 0 | 0 | 18 |
| src/risk/inside_conclusions.py | 112 | 0 | 4 | 81 |
| src/risk/second_list_conclusions.py | 23 | 0 | 1 | 24 |
| src/meta_risk/event_conclusions.py | 168 | 0 | 11 | 132 |
| thesis/raport/pytania_recenzenta.md | 114 | 0 | 16 | 118 |
| thesis/raport/karta_modelu.md | 28 | 0 | 0 | 24 |
| thesis/raport/karta_danych.md | 14 | 0 | 4 | 101 |
| thesis/raport/dziennik_i_plan.md | 49 | 0 | 2 | 24 |
| thesis/raport/dalsze_badania.md | 33 | 0 | 6 | 83 |
| thesis/raport/akapit_do_dyskusji.md | 8 | 0 | 0 | 16 |
| thesis/raport/wynik_testu_wielu_monet.md | 13 | 0 | 3 | 23 |

Raport składany automatycznie `thesis/raport/od_surowych_do_h8.md`: zgodny z zapisanym wynikiem.

## Niezgodne

Brak.

## Bez źródła

Liczby wyglądające na wynik, dla których nie wskazano źródła. Nie są przez to błędne: trzeba je sprawdzić ręcznie albo dopisać do mapy.

- src/risk/conclusions.py:5, **15%**: „…anej (rodzina HAR) mają łączną stratę VaR–ES niższą o ok. 3–15% niż symulacja historyczna i modele GAR…”
- src/risk/conclusions.py:9, **0%**: „… prognozie skali ryzyka nic nie dodają do ogona (zmiana ok. 0%). Model, w którym nastroje i niezgoda …”
- src/risk/conclusions.py:11, **0,0**: „…odniowym VaR/ES dodanie go do skali ryzyka zmienia stratę o 0,0–0,1% (nieistotnie wszędzie). Model ogon…”
- src/risk/conclusions.py:11, **0,1%**: „…owym VaR/ES dodanie go do skali ryzyka zmienia stratę o 0,0–0,1% (nieistotnie wszędzie). Model ogona za…”
- src/risk/conclusions.py:13, **4%**: „…óżnice między modelami z rodziny HAR mieszczą się zwykle w ±4% i poza pojedynczymi przypadkami są nie…”
- src/risk/conclusions.py:15, **3%**: „…Wielkość efektu.** Poprawy od sentymentu i reżimu wynoszą 1–3% straty — mało w porównaniu z różnicą m…”
- src/risk/conclusions.py:15, **15%**: „…żnicą między modelami z danymi 5-minutowymi a standardem (5–15%). Przy wielu porównaniach pojedyncze p…”
- src/risk/conclusions.py:15, **0,01**: „… standardem (5–15%). Przy wielu porównaniach pojedyncze p ≈ 0,01–0,05 trzeba czytać ostrożnie: test głów…”
- src/risk/conclusions.py:15, **0,05**: „…dardem (5–15%). Przy wielu porównaniach pojedyncze p ≈ 0,01–0,05 trzeba czytać ostrożnie: test główny (p…”
- src/risk/conclusions.py:17, **40%**: „…e nie wyższy zysk.** W strategii ze stałym poziomem ryzyka (40% rocznie, zmiana pozycji raz w tygodniu…”
- src/risk/conclusions.py:19, **10%**: „…**Dużych spadków nastroje nie zapowiadają.** Spadek o ponad 10% w tydzień jest praktycznie nieprzewidy…”
- src/risk/conclusions.py:19, **0,5**: „…znie nieprzewidywalny (AUC 0,50–0,59 w całym okresie, gdzie 0,5 to zgadywanie); sama częstość historycz…”
- src/risk/conclusions.py:21, **0,02**: „…zmienności: przy pięciu innych poprawa wynosi 1,7–2,1% (p < 0,02). **Drugie zastrzeżenie: źródło ceny.**…”
- src/risk/conclusions.py:21, **1,1%**: „…p = 0,02), ale przed poprawkami ten sam test nie przeszedł (1,1%, p = 0,07), więc wynik jest kruchy. Sz…”
- src/risk/conclusions.py:21, **0,07**: „… ale przed poprawkami ten sam test nie przeszedł (1,1%, p = 0,07), więc wynik jest kruchy. Szczegóły: no…”
- src/regimes/conclusions.py:9, **0,4**: „…* W tygodniach reżimu burzliwego rozrzut jest średnio o ok. 0,4 odch. std. wyższy niż w spokojnym, a śr…”
- src/regimes/conclusions.py:15, **0,01**: „…e stałymi przejściami (p ≈ 0,83; przed poprawieniem cen p ≈ 0,01). **Po 11.01.2024 jest najlepszy ze wsz…”
- src/regimes/conclusions.py:16, **0,02**: „…ozrzutem nie jest istotna (p ≈ 0,22; przed poprawieniem cen 0,02), a jego przekroczenia nie tworzą skupi…”
- src/divergence/conclusions.py:13, **1,9**: „…nie przewiduje istotnie zwrotu w kolejnych 30 dniach (|t| < 1,9). W najwyższym kwintylu rozbieżności tł…”
- src/divergence/conclusions.py:13, **20%**: „… kwintylu rozbieżności tłum − instytucje obsunięcia o ponad 20% zdarzają się częściej (ok. 26% dni wob…”
- src/divergence/conclusions.py:19, **80%**: „… z lat 2018–2021; teraz średnie liczone są przy co najmniej 80% dni okna. Ta poprawka osłabiła wynik d…”
- src/divergence/conclusions.py:19, **2,4**: „… wynik dla rozrzutu ponad poziomami indeksów (wcześniej t ≈ 2,4) i wzmocniła różnice kierunkowe. **Ogr…”
- src/etf/conclusions.py:9, **0,001**: „…ucje wyprzedzają tłum w sensie Grangera w obu okresach (p < 0,001), a po ETF-ach także wieloryby wyprzedz…”
- src/etf/conclusions.py:9, **0,04**: „…silniejsze przepływy idą od ceny: zwrot BTC → tłum (p Holma 0,04 przed ETF-ami i 0,07 po nich), a po ETF…”
- src/etf/conclusions.py:9, **0,07**: „…idą od ceny: zwrot BTC → tłum (p Holma 0,04 przed ETF-ami i 0,07 po nich), a po ETF-ach także zwrot → in…”
- src/etf/conclusions.py:9, **0,04**: „…07 po nich), a po ETF-ach także zwrot → instytucje (p Holma 0,04). Nastroje raczej podążają więc za ceną…”
- src/etf/conclusions.py:11, **0,07**: „…lu istotnie (LR ≈ 2,5, p ≈ 0,28; przed poprawieniem cen p ≈ 0,07). Przed ETF-ami wyższy rozrzut zwiększa…”
- src/etf/conclusions.py:13, **0,26**: „…ają (t ≈ 0,4; korelacja z pozycjami top traderów Binance ≈ −0,26) — sygnał jest specyficzny dla dużych t…”
- src/forecast/conclusions.py:3, **0,04**: „…ględem samego rynku jest istotna w teście Clarka-Westa (p ≈ 0,04), choć nie w ostrożniejszym teście Dieb…”
- src/forecast/conclusions.py:3, **0,2**: „…04), choć nie w ostrożniejszym teście Diebolda-Mariano (p ≈ 0,2). Przy 1 dniu wygrywa XGBoost. Kierunku…”
- src/forecast/conclusions.py:5, **20%**: „…sza ok. 1,4 raza. Chronos-2 początkowo wyprzedzał HAR o ok. 20% przy 1 dniu — sprawdziliśmy, że to nie…”
- src/forecast/conclusions.py:9, **0,05**: „…ch — poprawa jest istotna (p ≈ 0,04; przed poprawieniem cen 0,05–0,06, więc wynik jest kruchy), a w zbyt…”
- src/forecast/conclusions.py:9, **0,06**: „…poprawa jest istotna (p ≈ 0,04; przed poprawieniem cen 0,05–0,06, więc wynik jest kruchy), a w zbyt ostr…”
- src/forecast/conclusions.py:11, **0,2**: „… XGBoost ma błąd o 17–24% niższy niż HAR (R² poza próbą ok. 0,2) — nieliniowo łączy dzień tygodnia z po…”
- src/forecast/conclusions.py:13, **10%**: „…wersji bez kowariantów przy 1 i 7 dniach (błąd niższy o ok. 10% i 3%), ale przy 30 dniach wypada od ni…”
- src/forecast/conclusions.py:13, **3%**: „… bez kowariantów przy 1 i 7 dniach (błąd niższy o ok. 10% i 3%), ale przy 30 dniach wypada od niej go…”
- src/forecast/conclusions.py:13, **25%**: „…da od niej gorzej, a model liniowy ma tam błąd niższy o ok. 25%. Kontrola placebo (2.01.2027, reguła z…”
- src/forecast/conclusions.py:13, **2,5**: „… model zna dzień tygodnia, poprawa maleje do 1,0%. Przy ok. 2,5 tys. dni nauki prostsze modele są trudn…”
- src/forecast/conclusions.py:18, **2,5**: „…p ≈ 0,06–0,10). Prawdopodobna przyczyna: jeden szereg z ok. 2,5 tys. dni to za mało danych, by douczyć …”
- src/forecast/conclusions.py:22, **0,01**: „…. Test Clarka-Westa jest istotny w pięciu porównaniach (p ≤ 0,01), a przy 30 dniach w scenariuszu kroczą…”
- src/forecast/conclusions.py:22, **32%**: „…r, rentowności i inne) pogarsza prognozy na 7 i 30 dni o 10–32% (notebook 08) — pomaga tylko sygnał st…”
- src/forecast/conclusions.py:26, **0,5**: „…idywalności.** AUC 0,45 dla modeli na wszystkich zmiennych (0,5 = zgadywanie). Logit na samych warstwac…”
- src/macro/conclusions.py:7, **10%**: „…ełdy (opis, nie test).** Gdy S&P 500 ma dzień z najgorszych 10%, BTC też ma taki dzień w 17% przypadkó…”
- src/macro/conclusions.py:7, **10%**: „…ETF-ów i w 35% po nim (przedział 30–46%; bez związku byłoby 10%). Większość wzrostu wynika ze zwykłej …”
- src/macro/conclusions.py:15, **0,23**: „… spread Baa 0,20, GPR 0,12; MOVE sam p ≈ 0,046, po korekcie 0,23). Niezgoda grup zmienia je także po kon…”
- src/macro/conclusions.py:19, **0,00**: „…nariusza błąd jest niższy o 0,1–2,0% (test Clarka-Westa p ≈ 0,00–0,05). W modelach VaR/ES nie daje jedna…”
- src/macro/conclusions.py:19, **0,05**: „…sza błąd jest niższy o 0,1–2,0% (test Clarka-Westa p ≈ 0,00–0,05). W modelach VaR/ES nie daje jednak nic…”
- src/textinfo/conclusions.py:8, **1,7**: „…ewiduje zwrotów ani zmienności w horyzoncie 1–30 dni (|t| < 1,7, także bez Fear & Greed w kontrolach) i…”
- src/textinfo/conclusions.py:8, **1,8**: „…przedza zmian Fear & Greed (t ≈ 0; na niepełnych danych t ≈ 1,8 — ten słaby ślad zniknął po uzupełnieni…”
- src/textinfo/conclusions.py:14, **2,0**: „…jścia w burzę ani wyjścia z niej w kolejnym tygodniu (|t| < 2,0). Moc testu jest mała — w próbie jest t…”
- src/textinfo/conclusions.py:16, **0,047**: „…korekcie na 40 porównań zostaje tylko XRP i spór z SEC (p = 0,047, niższa zmienność), i to na granicy. Zn…”
- src/textinfo/conclusions.py:20, **0,001**: „…: wzmianki na X pomagają przewidzieć odsłony Wikipedii (p < 0,001), choć związek jest słaby. 9. **Farcas…”
- src/textinfo/conclusions.py:22, **1,08**: „…ązek jest słaby. 9. **Farcaster niczego nie zmienia.** Ton 1,08 mln wpisów krypto-natywnego tłumu nie z…”
- src/llm/conclusions.py:8, **99,9%**: „…. **Format.** Na trzy dozwolone odpowiedzi przypada średnio 99,9% prawdopodobieństwa pierwszego słowa — …”
- src/llm/conclusions.py:16, **1,4**: „…ienności (kontrole jak w notebooku 10): wszystkie t poniżej 1,4 co do wartości bezwzględnej, znaki ujem…”
- src/llm/conclusions.py:18, **20%**: „…je cenę BTC dla dat do początku 2024 r. z medianą błędu ok. 20%. Od 2024 r. tkwi przy ok. 43 tys. USD,…”
- src/llm/conclusions.py:18, **0,99**: „…ssy było jednak niskie: 2018 — 0,01, 2022 — 0,45, wobec ok. 0,99 w latach hossy. Model nie zna tygodni, …”
- src/llm/conclusions.py:33, **123,456**: „… trafia pod koniec 2025 r. tylko przypadkiem, bo odpowiada „123,456.78”, a tyle właśnie kosztował bitcoin. …”
- src/llm/conclusions.py:39, **2,7**: „…en, nie z dokumentacji; - okres po dacie wiedzy krótki (ok. 2,7 roku, 987 dni w teście maskowania); - m…”
- src/text/bots_conclusions.py:5, **70%**: „…ów, a udział botów rośnie od kilku procent w 2023 r. do ok. 70% w latach 2025–2026. Na Reddicie boty t…”
- src/text/bots_conclusions.py:13, **0,001**: „…rzejściach MS-GARCH: 5% −1,6%, p ≈ 0,002 (przed: −1,7%, p < 0,001). 4. **Decyzja:** wersja bez botów jes…”
- src/text/bots_conclusions.py:17, **28%**: „…essed/bots/z_botami/`). 5. **Naprawa danych przy okazji:** 28% postów Bluesky (392 tys.) nie miało da…”
- src/risk/council_conclusions.py:13, **0,028**: „… = 0,021). Przed poprawieniem cen ten test przechodził (p = 0,028), więc uznajemy go za niezaliczony. 6.…”
- src/risk/robust_conclusions.py:8, **100%**: „…ru funkcji straty.** Po ETF-ach model H8 jest lepszy dla 98–100% progów na diagramach Murphy'ego i dla …”
- src/risk/robust_conclusions.py:15, **0,001**: „…dy o 7,6%, a w pozostałych dniach spada o 0,7% (różnica p < 0,001). Prawie wszystkie takie dni (121 ze 12…”
- src/risk/robust_conclusions.py:16, **0,19**: „…, znajduje ją w oknie 02.2025–12.2026, ale nieistotnie (p = 0,19). Podział na ETF-ach musi więc wynikać …”
- src/risk/robust_conclusions.py:17, **0,058**: „…ych cenach przechodzi: −1,4%, p = 0,024 (przed poprawką p = 0,058, więc wynik jest kruchy, i nie przechod…”
- src/risk/robust_conclusions.py:21, **1,2%**: „…szą do H8.** Bez sentymentu postów mediana jest taka sama (−1,2%). Zysk pochodzi z zachowań rynkowych (…”
- src/risk/robust_conclusions.py:25, **0,03**: „…a między grupami (t = 2,1). To dwie różne rzeczy (korelacja 0,03). 14. **ES z modeli HAR jest zbyt ostro…”
- src/risk/robust_conclusions.py:29, **30%**: „… poprawieniu cen. Trzeba też napisać trzy zastrzeżenia: ok. 30% zysku znika bez jednej miary z jednej …”
- src/risk/robust_conclusions.py:29, **0,012**: „…ry z jednej giełdy (nastroje wciąż wtedy biją fałszywe, p = 0,012; notebook 12), model nie był sprawdzony…”
- src/risk/inside_conclusions.py:11, **20%**: „… Binance −0,11). OKX obejmuje 5% największych kont, Binance 20%. - **To wolny sygnał, a nie wiadomo…”
- src/risk/inside_conclusions.py:18, **1,1%**: „…m test główny liczyliśmy przed poprawkami i nie przeszedł (−1,1%, p = 0,07). Między podejściami zmienił…”
- src/risk/inside_conclusions.py:18, **0,07**: „…wny liczyliśmy przed poprawkami i nie przeszedł (−1,1%, p = 0,07). Między podejściami zmieniły się daty …”
- src/risk/inside_conclusions.py:31, **0,02**: „…0. **Od miary zmienności** (pięć innych: −1,7 do −2,1%, p < 0,02), **od opóźnienia danych o dzień** (−1,…”
- src/risk/second_list_conclusions.py:9, **0,001**: „… natomiast w 15 minutach **przed** wiadomością (+0,02%, p < 0,001). Wpis zwykle opisuje więc coś, na co r…”
- src/meta_risk/event_conclusions.py:5, **1,5**: „…0,049). Szok wygasa szybko: czas powrotu zmienności poniżej 1,5× tła wynosi **10–20 minut**, co wyjaśni…”
- src/meta_risk/event_conclusions.py:11, **0,14**: „…nie istotnego skoku zmienności ponad kontrolę `-7d` ET (p > 0,14). U Muska lekko podwyższona jest zmienn…”
- src/meta_risk/event_conclusions.py:16, **81,000**: „…2019–2026).** - **Relacje ceny** (*„Bitcoin falls under $81,000”*, n = 466) to najsilniejszy przykład o…”
- src/meta_risk/event_conclusions.py:17, **0,12**: „…a** (n = 926) nie zmieniają zmienności w skali 5 minut (p > 0,12 po wpisie). Nawet 10% wpisów o BTC z na…”
- src/meta_risk/event_conclusions.py:17, **10%**: „…iają zmienności w skali 5 minut (p > 0,12 po wpisie). Nawet 10% wpisów o BTC z największym zasięgiem m…”
- src/meta_risk/event_conclusions.py:22, **10%**: „…istotnie). Sama różnica nachyleń jest jednak tuż za progiem 10% (p = 0,104), a po godzinie znika (p = …”
- src/meta_risk/event_conclusions.py:28, **0,12**: „…1.2021).** Inflacja wyższa od oczekiwań o jedno odchylenie (0,12 pkt %) obniża cenę BTC o **0,81%** w 15…”
- src/meta_risk/event_conclusions.py:30, **0,001**: „…** wobec **0,19%** o tej samej porze tydzień wcześniej (p < 0,001). W pół godziny po komunikacie o 14:00 …”
- src/meta_risk/event_conclusions.py:30, **0,001**: „… komunikacie o 14:00 jest to **0,40%** wobec **0,22%** (p < 0,001). Okna mają różną długość, więc porównu…”
- src/meta_risk/event_conclusions.py:40, **14%**: „…99%: 0,95–1,64). Same usuwane monety tracą względem BTC ok. 14% w cztery godziny, ale spadek zaczyna s…”
- src/meta_risk/event_conclusions.py:40, **9%**: „… ale spadek zaczyna się już przed wpisem na Telegramie (ok. 9% w poprzedzające pół godziny). To ważne…”
- thesis/raport/pytania_recenzenta.md:14, **1,2%**: „…sama analiza osłabia wynik główny: jeśli prawdziwy efekt to 1,2%, istotny wynik zawyża go średnio 1,6 r…”
- thesis/raport/pytania_recenzenta.md:17, **1,1%**: „…t na cenach z samej Binance przed poprawkami nie przeszedł (1,1%, p = 0,07), a po nich przeszedł (1,6%,…”
- thesis/raport/pytania_recenzenta.md:17, **0,07**: „…h z samej Binance przed poprawkami nie przeszedł (1,1%, p = 0,07), a po nich przeszedł (1,6%, p = 0,02).…”
- thesis/raport/pytania_recenzenta.md:40, **20%**: „…tej samej nazwy to nie jest ta sama wielkość. Binance liczy 20% największych kont i proporcja waha się…”
- thesis/raport/pytania_recenzenta.md:40, **0,7**: „…nce liczy 20% największych kont i proporcja waha się tam od 0,7 do 2,7. OKX liczy 5% i proporcja stoi b…”
- thesis/raport/pytania_recenzenta.md:40, **2,7**: „…zy 20% największych kont i proporcja waha się tam od 0,7 do 2,7. OKX liczy 5% i proporcja stoi blisko 0…”
- thesis/raport/pytania_recenzenta.md:40, **0,9**: „…się tam od 0,7 do 2,7. OKX liczy 5% i proporcja stoi blisko 0,9. Na OKX podąża za ceną z ostatniego tyg…”
- thesis/raport/pytania_recenzenta.md:46, **0,058**: „…i kruchy: −1,4% (p = 0,024), ale przed poprawieniem cen p = 0,058. ## O ogólność **11. Dlaczego efekt z…”
- thesis/raport/pytania_recenzenta.md:54, **8%**: „…,99). Gdyby spadki przy dużej niezgodzie były głębsze o ok. 8%, test wykryłby to z prawdopodobieństwe…”
- thesis/raport/pytania_recenzenta.md:54, **84%**: „…ły głębsze o ok. 8%, test wykryłby to z prawdopodobieństwem 84%. H8 opisujemy więc jako wynik dla Bitc…”
- thesis/raport/pytania_recenzenta.md:57, **0,86**: „… ze średnią zmiennością, i nie widzi zmiany po ETF-ach (p = 0,86; przy krótszym, 5-dniowym oknie zmiana …”
- thesis/raport/pytania_recenzenta.md:57, **0,045**: „… (p = 0,86; przy krótszym, 5-dniowym oknie zmiana jest: p = 0,045). U nas ton postów też nie poprawia pro…”
- thesis/raport/pytania_recenzenta.md:60, **0,0772**: „…y nasz model odniesienia ma 0,0757, a ich najlepszy wariant 0,0772, więc nie porównujemy się ze słabym prz…”
- thesis/raport/pytania_recenzenta.md:80, **2,0%**: „….05.2027, czyli 160 dni, a jego moc to tylko 31% dla efektu 2,0% i 9% dla o połowę mniejszego. Jego war…”
- thesis/raport/pytania_recenzenta.md:80, **1,2%**: „…dzie pojedynczym potwierdzeniem. Jeśli prawdziwa poprawa to 1,2%, na wykrycie jej z szansą 80% trzeba o…”
- thesis/raport/pytania_recenzenta.md:80, **80%**: „…. Jeśli prawdziwa poprawa to 1,2%, na wykrycie jej z szansą 80% trzeba ok. 8 lat danych po ETF-ach, a …”
- thesis/raport/karta_danych.md:45, **19%**: „…ay. The error exceeds 1% on 401 of 1,096 days in 2024–2026 (19% at most). Daily means of the long/shor…”
- thesis/raport/karta_danych.md:49, **0.3%**: „…early all before 2023 (for example, 14 December 2021 shows −0.3% where Binance and Coinbase both show +…”
- thesis/raport/karta_danych.md:49, **3.45%**: „…mber 2021 shows −0.3% where Binance and Coinbase both show +3.45%). Since 24 December 2026 the panel use…”
- thesis/raport/karta_danych.md:53, **85%**: „…e, while the tone model was trained on English. On Bluesky, 85% of posts with a language tag are Engli…”
- thesis/raport/dziennik_i_plan.md:14, **1,7**: „… wstępnie nie | Posty nie mają mocy prognostycznej (\|t\| < 1,7); ton GDELT działa przekornie dla zwrot…”
- thesis/raport/dziennik_i_plan.md:16, **0,001**: „…→ +0,19% i 1,6× (równość nachyleń zmienności odrzucona, p < 0,001); w bessie BTC reakcja ~3× silniejsza (…”
- thesis/raport/dalsze_badania.md:9, **80%**: „…: | Prawdziwa poprawa prognoz | Dni, by wykryć ją z szansą 80% | Lata | |---|---|---| | 2,0% (wynik g…”
- thesis/raport/dalsze_badania.md:11, **2,0%**: „…z | Dni, by wykryć ją z szansą 80% | Lata | |---|---|---| | 2,0% (wynik główny) | 1070 | 2,9 | | 1,2% (…”
- thesis/raport/dalsze_badania.md:12, **1,2%**: „…Lata | |---|---|---| | 2,0% (wynik główny) | 1070 | 2,9 | | 1,2% (typowy wariant, ostrożny szacunek) | …”
- thesis/raport/dalsze_badania.md:13, **1,0%**: „…| 1,2% (typowy wariant, ostrożny szacunek) | 2972 | 8,1 | | 1,0% | 4279 | 11,7 | Po ETF-ach mamy 1076 …”
- thesis/raport/dalsze_badania.md:31, **80%**: „…nność z 30 dni; burza to zmienność z 7 dni wyższa niż przez 80% ostatniego roku; przez pierwsze 7 dni …”
- thesis/raport/dalsze_badania.md:52, **20%**: „…wyprzedza** (`src/summary/stress_breadth.py`). - Gdy ponad 20% altcoinów jest w stresie, a Bitcoin je…”
- thesis/raport/wynik_testu_wielu_monet.md:27, **8%**: „… monetach. - To nie wynika z małej liczby danych: efekt ok. 8% test wykryłby z prawdopodobieństwem 84…”
- thesis/raport/wynik_testu_wielu_monet.md:27, **84%**: „…by danych: efekt ok. 8% test wykryłby z prawdopodobieństwem 84%, a średnia zmiana straty wynosiłaby wt…”
- thesis/raport/wynik_testu_wielu_monet.md:27, **0,047%**: „…odobieństwem 84%, a średnia zmiana straty wynosiłaby wtedy −0,047%. - H8 należy opisywać jako wynik dla B…”

## Zgodne

Pełna lista ze źródłami jest w `wyniki_kontroli_liczb.csv`.

## Zdania o H8 lub niezgodzie przed ETF-ami

Wypisane do ręcznego przejrzenia: te zdania nie mogą obiecywać więcej, niż pokazują wyniki przed ETF-ami.

- src/divergence/conclusions.py:3: Ponad nastrojem samego tłumu niezgoda wnosi informację **tylko po wejściu ETF-ów** — wcześniej ryzyko zapowiadała głównie euforia tłumu (test zmiany: notebook 09).
- src/divergence/conclusions.py:11: **Po wejściu ETF-ów niezgoda zyskuje znaczenie.** Przed 11.01.2024, przy kontroli poziomów trzech indeksów, zmienność zapowiada nastrój tłumu (t ≈ 2,4), a rozrzut nie (t ≈ 0,8); po wejściu ETF-ów rozrzut jest istotny (t ≈ 2,5), a tłum słabnie do granicy istotności (t ≈ 1,7).
- src/etf/conclusions.py:3: **Wynik dla H6: słabe potwierdzenie, odporne na skład indeksów.** Kierunek zmian po wejściu ETF-ów jest spójny z hipotezą: po ETF-ach zmienność zapowiada niezgoda grup, której wcześniej nie było widać, a instytucje silniej prowadzą pozostałe grupy.
- src/etf/conclusions.py:5: **Niezgoda zyskuje znaczenie, tłum słabnie tylko trochę.** Przed 11.01.2024 wzrost nastroju tłumu o jedno odchylenie standardowe podnosił zmienność w kolejnych 30 dniach o ok. 6% (t ≈ 2,4), a rozrzut grup nie miał znaczenia (t ≈ 0,8).
- src/etf/conclusions.py:11: Kierunek zgadza się z tym, że prognozy ryzyka z niezgodą zyskują tylko po ETF-ach (H5 i H8), ale o istotności rozstrzyga test LR, a on zmiany nie potwierdza.
- src/etf/conclusions.py:13: Na wspólnej próbie od 2021 r., gdy ta miara jest dostępna w obu okresach, wzór H6 się utrzymuje: rozrzut ponad poziomami grup przed ETF-ami t ≈ 0,2, po nich t ≈ 2,5.
- src/macro/conclusions.py:13: Przy ICEA, UCRY i TEU rozrzut traci istotność (t ≈ 1,3–2,0), ale te indeksy kończą się w 01.2025 lub 05.2023, więc próba obejmuje głównie okres przed ETF-ami — gdy rozrzut i tak nie działał (notebook 09).
- src/meta_risk/event_conclusions.py:38: Bitcoina ruszają dane o inflacji i rynku pracy, a wcześniej ruszał go tylko Fed (opis, 11 rodzajów zdarzeń).** W latach 2018–2021 zmienność po danych z USA była zwykła, nawet po CPI (1,08 raza); wyższa była tylko po decyzjach Fed (1,64).
- src/regimes/conclusions.py:3: Poza próbą pomaga to w prognozie zmienności **tylko po wejściu ETF-ów**; na całym okresie 2021–2026 przewagi nie ma.
- src/regimes/conclusions.py:13: **Poza próbą (prognozy kroczące 2021–2026) efekt widać tylko po wejściu ETF-ów.**
- src/regimes/conclusions.py:15: **Po 11.01.2024 jest najlepszy ze wszystkich pięciu (błąd niższy o ok. 4,6%, p ≈ 0,002)**, a przed ETF-ami nieco gorszy (o ok. 3%, p ≈ 0,12).
- src/risk/conclusions.py:7: Przed ETF-ami różnicy nie ma.
- src/risk/conclusions.py:15: Za efektem przemawia raczej spójność — po ETF-ach wszystkie porównania „z informacją o nastrojach / reżimie vs bez niej” dają niższą stratę, a przed ETF-ami nie.
- src/risk/council_conclusions.py:5: Przed ETF-ami prawdziwe nastroje nie różnią się od fałszywych (p = 0,35).
- src/risk/inside_conclusions.py:13: - **Luka w danych nie tłumaczy, dlaczego H8 nie działa przed ETF-ami.** W panelu brakuje tej miary przez 315 dni, prawie cały 2022 r., bo pola w plikach Binance były puste (21 z tych dni giełda uzupełniła dopiero 22.12.2026, po naszym pobraniu).
- src/risk/inside_conclusions.py:13: W dniach, w których była dostępna, H8 przed ETF-ami też przegrywa z samym rynkiem (+0,96%, przedział 90%: −0,31 do +2,34), a w 2021 r. z pełnymi danymi o 2,34%.
- src/risk/inside_conclusions.py:25: Rodzaj spadku nie wyjaśnia sprawy: po ETF-ach H8 zyskuje i przy powolnym osuwaniu, i przy nagłym skoku, a przed nimi w obu traci.
- src/risk/inside_conclusions.py:27: Przed ETF-ami H8 nie pomagała przy żadnym udziale od 5% w górę.
- src/risk/robust_conclusions.py:15: Bez tych dwóch tygodni nastroje przed ETF-ami nadal lekko szkodzą (+0,6%; sprawdzone po obejrzeniu wykresu).
- thesis/raport/dziennik_i_plan.md:13: | **H8 (główna)** — modele ryzyka z sentymentem i reżimem lepsze poza próbą | 🟡 słabe potwierdzenie, tylko po ETF-ach | Dane 5-min i rynek opcji: −4–17% straty VaR–ES względem standardu.
- thesis/raport/dziennik_i_plan.md:13: W turnieju zmienności warstwy przy 30 dniach pomagają tylko po ETF-ach (−10%), przed ETF-ami szkodzą (+24%).
- thesis/raport/dziennik_i_plan.md:18: | H5 — rozbieżność steruje przejściami reżimów | 🟡 w próbie tak, poza próbą tylko po ETF-ach | p = 0,004 po kalibracji (teoretyczne 0,001); q ≈ 0,061; bez top_pos_ls p = 0,02 (od 2021: 0,28).
- thesis/raport/porownanie_z_literatura.md:10: Niezgoda przed sesją wiąże się z zakresem dziennym BTC (0,0033; istotne na 1%), ale nie pozwala przewidzieć skrajnie ujemnych zwrotów. | Zgodne z nami: ich próba kończy się przed ETF-ami, a u nas w tym okresie warstwy też nie poprawiają VaR/ES.
- thesis/raport/porownanie_z_literatura.md:118: Zastrzeżenia: przed ETF-ami te same nastroje pogarszają wynik (+1,7%), na całym okresie zmiana wynosi 0, a model H8 po ETF-ach nie różni się istotnie od lasu bez nastrojów (−0,7%, p 0,22).
- thesis/raport/preregistracja_h8v2.md:7: Wersja 1 pomaga tylko po wejściu ETF-ów, a w okresach stresu nastroje szkodzą.
- thesis/raport/preregistracja_prognoz_na_zywo.md:7: Na danych historycznych efekt widać tylko po wejściu ETF-ów.
- thesis/raport/pytania_recenzenta.md:43: Jednak w dniach, w których ta miara była dostępna, H8 przed ETF-ami też przegrywa z samym rynkiem (+0,96%), a w 2021 r. przy pełnych danych o 2,34%.
- thesis/raport/pytania_recenzenta.md:66: Przed ETF-ami takiej trafności nie było (43% wobec 49%).
- thesis/raport/pytania_recenzenta.md:83: Jest słabszy: p = 0,004 po kalibracji symulacją, q ≈ 0,061, czyli tuż za granicą poprawki, a poza próbą widać go tylko po wejściu ETF-ów.
