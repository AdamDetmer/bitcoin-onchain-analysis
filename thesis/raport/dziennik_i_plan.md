# Dziennik prac i plan dalej

Stan na 24.12.2026 (tabela hipotez po przeliczeniu na poprawionych cenach). Plik roboczy: co zrobiliśmy, co zrobił Gemini, co wyszło słabo i nad czym trzeba jeszcze popracować. Aktualizować po każdym większym kroku.

Legenda: ✅ zrobione · 🟡 zrobione, ale wynik słaby lub niepełny · ❌ wynik negatywny · ⏳ w toku · 🔧 do poprawy

---

## 1. Stan hipotez w skrócie

| Hipoteza | Stan | Wynik w jednym zdaniu | Notebook |
|---|---|---|---|
| **H8 (główna)** — modele ryzyka z sentymentem i reżimem lepsze poza próbą | 🟡 słabe potwierdzenie, tylko po ETF-ach | Dane 5-min i rynek opcji: −4–17% straty VaR–ES względem standardu. Dłuższa ocena 2021–2026 (`src/risk/long_eval.py`): w całym okresie nastroje i reżimy nic nie dają; po ETF-ach łączna strata VaR–ES niższa o 1,2–2,1% (model główny: p = 0,006; Romano–Wolf p = 0,025 w rodzinie 6 porównań łącznej straty; w całym rejestrze 92 testów q_BH = 0,062 i q_BY = 0,317). Typowy z 2592 wariantów daje ok. 1,2%, a średnio dla 12 godzin końca doby 0,7% (p = 0,10). Nowa eksploracyjna diagnostyka na tych samych prognozach (nie jest niezależną replikacją): blokowy bootstrap 1–60 dni p = 0,008–0,013 (bez poprawki za wybór długości bloku); po usunięciu każdego kwartału efekt pozostaje ujemny (od −2,35% do −1,39%). Nie zmienia globalnej korekty H8. W turnieju zmienności warstwy przy 30 dniach pomagają tylko po ETF-ach (−10%), przed ETF-ami szkodzą (+26%). Test w przód (prognozy na żywo) od 23.12.2026. | 05 |
| H1 — tekst ponad rynkiem i F&G | 🟡 wstępnie nie | Posty nie mają mocy prognostycznej (\|t\| < 1,1); ton GDELT działa przekornie dla zwrotów (t ≈ −3,2). Pełny Reddit tego nie zmienił. | 10 |
| H2 — uwaga → zmienność, ton → reżim | 🟡 połowicznie | Uwaga zapowiada zmienność (Guardian t ≈ 3,5, Wikipedia, Google). Ton nie zmienia reżimów, ale przejść jest tylko 5–8. | 10 |
| H3 — asymetryczne reakcje na zdarzenia | ✅ zrobione | Szoki po CPI, FOMC i NFP są silne i krótkie (10–20 min). **Asymetria:** zaskoczenie jastrzębie (wzrost rentowności 2Y) → −0,30% w 15 min i skok zmienności 2,0× tła; gołębie → +0,19% i 1,6× (równość nachyleń zmienności odrzucona, p < 0,001); w bessie BTC reakcja ~3× silniejsza (p = 0,015); placebo czyste. Wpisy Muska, Trumpa, Telegrama i Bluesky opisują rynek, nie go wyprzedzają. | 07 |
| H4 — rozbieżność wyprzedza ryzyko | ✅ potwierdzona, 🔧 krucha | Rozrzut t ≈ 2,2–2,7. Sygnał niesie jedna miara (top_pos_ls), a bez niej t ≈ 0,7. **24.12: ta sama miara z OKX go nie powtarza** (t ≈ −0,6, od 07.2024). | 02 |
| H5 — rozbieżność steruje przejściami reżimów | 🟡 w próbie tak, poza próbą tylko po ETF-ach | p = 0,004 po kalibracji (teoretyczne 0,001); q ≈ 0,058; bez top_pos_ls p = 0,02 (od 2021: 0,28). Poza próbą: cały okres p = 0,83, po ETF-ach błąd zmienności −4,6% (p = 0,002). | 03 |
| H6 — ETF-y zmieniły role uczestników | 🟡 słabe potwierdzenie | Chow p = 0,53; sup-Wald p ≈ 0,10–0,17. Instytucje silniej prowadzą tłum (spillover 4% → 8%). | 09 |
| H7 — powiązania z rynkami zależą od reżimu | ❌ nie w tej postaci | Powiązania zależą od okresu (instytucjonalizacja), a nie od reżimu. Z miar niepewności działają MOVE i ICEA. | 08 |

---

## 2. Co zrobiliśmy (Claude) — od ostatniego commita

### Turniej modeli zmienności (notebook 04)
- ✅ **Spread Baa**: poprawa przy każdym horyzoncie, istotna w Clarku-Weście; najlepszy model przy 30 dniach. Pełna grupa makro pogarsza prognozy o 10–29%.
- ❌ **Dostrojenie Chronos-2** (obowiązkowe od promotora) — `src/forecast/finetune.py`:
  - siatka LoRA i pełnego dostrajania × 100/300/1000 kroków, wybór na 2024 r.;
  - na walidacji do −6% błędu względem zero-shot;
  - **w teście 2025–2026 przewaga zniknęła**: wariant „sama zmienność” jest o 6–34% gorszy od zero-shot. Wariant „z rynkiem i warstwami” daje −13% przy 30 dniach tylko w schemacie A;
  - przegrywa z modelem liniowym HAR + rynek + warstwy o 8–27%, więc nie wchodzi do VaR/ES;
  - techniczne: scalanie LoRA i ponowne douczanie zawieszało proces. Schemat B dostraja więc co miesiąc od modelu bazowego, a wyniki zapisują się po każdym kroku (`ft_parts/`).

### Odporność i nowe analizy
- ✅ **Poprawka danych** w `src/divergence/index.py`: pojedyncze brakujące dni RV kasowały całe okna 30-dniowe. Po poprawce przeliczone H4, H6 i H7.
- ✅ **Indeks o stałym składzie** i analiza „bez jednej miary” (`src/etf/analysis.py`, sekcja 6 notebooka 09): **sygnał niezgody pochodzi z top_pos_ls** (pozycje long/short największych traderów Binance).
- ✅ **H6** (notebook 09): Chow, sup-Wald, kroczące współczynniki, spillover i Granger, TVTP z interakcją.
- ✅ **H8 bez top_pos_ls** (`src/risk/robust_layers.py`, sekcja 4a notebooka 05): dla ES 5% po ETF-ach zostaje −1,4% (p ≈ 0,05); dla 2,5% i 1% efekt znika.
- ✅ **H7** (notebook 08): MOVE i ICEA istotne. Rozrzut jest istotny ponad miarami z pełnego okresu (t = 2,1–2,8).
- ✅ **H1/H2** (notebook 10, `src/textinfo/`): echo, regresje prognostyczne, wyprzedzanie F&G, logit przejść.
- ✅ Raport dla promotora (`thesis/raport/stan_projektu.html`) i notebook 00 zaktualizowane.

### Wpisy kluczowych kont bez kosztów (zamiast scrapingu X) — 20.12
- ✅ **Bluesky** (`src/events/bluesky_live.py`): archiwum i strumień na żywo (Jetstream) z webhookami. 11 kont zweryfikowanych domeną: Watcher Guru, Whale Alert, Fed, Nick Timiraos (WSJ), Decrypt, CoinDesk, crypto.news, Reuters, WSJ, FT, CNBC. Archiwum: `data/raw/events/bluesky_posts.parquet`, na żywo: `bluesky_live/`.
- ⏸️ Nasłuchy na żywo Telegrama i Bluesky zatrzymane 22.12 (zrywały się przy uśpieniu, webhooków nie używamy). Zamiast nich co tydzień: `python -m src.events.telegram_channels backfill --since <data>` i `python -m src.events.bluesky_live backfill`.
- ✅ **Telegram** (`src/events/telegram_channels.py`): oficjalne API (Telethon), 7 kanałów (Watcher Guru, Whale Alert, Walter Bloomberg, Cointelegraph, Binance Announcements, Wu Blockchain, Lookonchain). 🔧 Wymaga jednorazowego logowania użytkownika (`TELEGRAM_API_ID`/`HASH` w `.env`, potem `login`).
- ✅ **Uwaga na X 2024–2026** (`src/text/x_cashtags.py`): dzienne wzmianki $BTC z Kaggle (CC BY 4.0), główna miara to udział $BTC we wszystkich wzmiankach. 🔧 Do włączenia w H2 (notebook 10).
- ❌ **Zbiór „Bitcoin Tweets 2025–2026” (Kaggle, pokeash) jest podróbką**: to tweety z 2021 r. z datami przesuniętymi o 5 lat (te same teksty i autorzy, żadne konto nie powstało po 07.2021). Odrzucony. Wniosek: każdy nowy zbiór z Kaggle sprawdzać pod kątem duplikatów ze starymi zbiorami.
- ✅ Wpisy z Bluesky i Telegrama włączone do H3 (`src/meta_risk/social_shock.py`, sekcja 4 notebooka 07). Rodziny: relacje ceny, wiadomości o BTC i makro (też top 10% zasięgu), włamania, Whale Alert na giełdę i z giełdy (≥ 50 mln USD). Kontrola −7 dni ET, test przed/po wpisie, wykluczenie okien publikacji makro, deklasteryzacja 60 min, regresja godzinowa w obie strony i ocena poza próbą. Wynik: wpisy odzwierciedlają rynek, nie wyprzedzają go.

### LLM jako klasyfikator (obowiązkowe od promotora) — ✅ (20.12)
- ✅ Próbka: 305 tys. tekstów (tweety, Bluesky, Reddit, Hacker News, CryptoVision) i 13,5 tys. do sprawdzenia filtra botów (`src/llm/sample.py`); klasyfikacja Qwen3-4B z prawdopodobieństw etykiet (`classify.py`), analiza (`analysis.py`), wnioski (`conclusions.py`), notebook 11.
- ✅ **Wyniki:** (⚠️ skorygowane 22.12, niżej) LLM mierzy nastrój trafniej niż Twitter-RoBERTa (korelacja z F&G wyższa we wszystkich korpusach, Reddit 0,33 vs 0,04), ale nie przewiduje zwrotów ani zmienności (H1 bez zmian, |t| < 1,4). Data wiedzy z testu cen: 04.2024 (od 2024 r. model tkwi przy ~43 tys. USD, od 12.2024 odmawia). Bez tekstu: trafność kierunku 7 dni 56,7% vs „zawsze wzrost” 55,4%, AUC 0,55 — brak wiedzy o tygodniach, ale model zna kierunek lat bessy (P(wzrost) 2018: 0,01, 2022: 0,45). Maskowanie: korelacja oryginał–maska 0,84; różnica oryginał − maska przewiduje zwrot t+1 tylko przed datą wiedzy (t = 1,63, p = 0,10; po: −0,28) — kierunek zgodny z przeciekiem, nieistotny. Filtr botów: LLM częściej uznaje za boty posty oznaczone (tweety 88% vs 65%, Bluesky 58% vs 36%), na Reddicie odwrotnie (20% vs 28%).
- 🔧 Naprawione przy analizie: wzorzec plików `sent_*` łapał `sent_masked_*` (duplikaty); odmowy podania ceny były parsowane jako numer dnia (stąd fałszywa data wiedzy 2014).
- 🔧 Dalej: klasyfikacja nowych lat Reddita (uzupełnienie), destylacja do własnego modelu (trening przed 04.2024, test po), etykiety LLM dla wpisów H3.

### Prognozy na żywo i dłuższa ocena H8 (20.12)
- ✅ **Prognozy na żywo** (`src/live/forecast.py`, `evaluate.py`, `run_daily.cmd`): codziennie po północy UTC modele z H8 uczą się na danych do wczoraj i zapisują VaR/ES na 1, 7 i 30 dni oraz ekspozycję strategii o stałym ryzyku do `reports/live/forecasts.csv`. Plik jest tylko dopisywany, a `ledger.jsonl` to łańcuch hashy (SHA-256; `--verify`). Ocena po fakcie: `python -m src.live.evaluate`. ✅ Zadanie „BTC prognoza ryzyka” w Harmonogramie zadań Windows: codziennie 01:20, z wybudzaniem ze snu i nadrabianiem po włączeniu; pierwsza prognoza na 21.12.2026. Usunięcie: `schtasks /Delete /TN "BTC prognoza ryzyka" /F`. ❌ Lokalnie nie działa: komputer usypia się w trybie Modern Standby, który ignoruje wybudzanie przez Harmonogram (21.12 brak prognozy).
- ✅ **GitHub Actions (21.12):** `src/live/ci_update.py` (minimalne odświeżenie 18 źródeł, ok. 10 min), `python -m src.live.forecast --ci`, workflow `src/live/repo_template/live_forecast.yml` (00:17 UTC + zapas 01:47 UTC, pamięć podręczna danych w Actions, commit prognoz przez robota), `python -m src.live.export_repo <katalog>` składa prywatne repo (kod bez `src/hourly`, snapshot danych 59 MB, bez kluczy). Złożone w `../btc-live-forecast`; test pełnego przebiegu z samego snapshotu: OK. Sekrety repo: `FRED_API_KEY`, `GUARDIAN_API_KEY`.
- 🔧 Naprawione przy okazji: (1) archiwum Binance publikuje paczkę dnia D ok. 02:40 UTC dnia D+1 — ostatni dzień RV z API Binance (`data-api.binance.vision`, RV identyczna z archiwum), bez tego prognoza o 00:20 UTC zawsze by odmówiła; (2) końce linii `\r\n` w Windows psuły weryfikację łańcucha hashy; (3) blockchain.com: niedziałający wykres utxo-count nie blokuje pozostałych.
- ✅ Pierwszy przebieg Actions (21.12, ręczny, wpis oznaczony jako spóźniony): Binance i Deribit działają z serwerów w USA; ❌ przepływy ETF (Farside) blokują serwery GitHuba — 🔧 potrzebne inne źródło. Lokalne zadanie w Harmonogramie usunięte (22.12).
- ✅ **H8 pod lupą (22.12, notebook 12)**: (1) placebo „fałszywy tłum” — żaden z 500 przesuniętych szeregów nie dorównał prawdziwym nastrojom po ETF-ach (−2,1% wobec mediany +0,7%, p 0,002; test 2025–2026 p 0,004; cały okres p 0,014; przed ETF-ami p 0,32), dla rady po ETF-ach p 0,004; (2) rada ekspertów (`src/risk/council.py`): z tłumem vs bez −1,1% (t = −4,5), ale ten test był źle zaprojektowany (dołożone modele to odmiany HAR + rynek); uczciwa kontrola z kopiami bez nastrojów: −0,46% na całym okresie (p 0,048), po ETF-ach −0,92% (p 0,013), przed ETF-ami 0. Rada nie bije jednak samego HAR + rynek (+0,9%, n.i.); (3) samokorygujący się VaR: odsetek przekroczeń bliżej celu, strata bez poprawy (+0,4–0,7%, n.i.).
- 🟡 **Metody innych autorów (22.12)**: przegląd w `thesis/raport/porownanie_z_literatura.md`. (1) Nastroje dodane do GAS, ES-CAViaR i dwóch lasów (`src/risk/literature.py`): średnio −0,12% po ETF-ach (p 0,28), czyli **efekt H8 nie powtarza się w innych klasach modeli**; pomagają tylko w GAS (−0,77%, p RW 0,032). (2) Kontrola ogona zależnego od samego rynku (`src/risk/tail_control.py`): nastroje dokładają −1,97% (p jednostronne 0,028), więc zysk H8 nie wynika z samej elastyczności ogona. (3) Las na standaryzowanych zwrotach bez nastrojów bije HAR + rynek (−1,5%, p 0,015 bez korekty) i po ETF-ach jest nie do odróżnienia od modelu H8 — mocny konkurent. (4) Średnia HAR + Chronos-2 pomaga samemu HAR, nie pomaga HAR + rynek. Luka badawcza: Farzulla (arXiv 2602.07018) stawia hipotezę „detal vs instytucje → zmienność” i jej nie testuje.
- ❌ **Własny model sentymentu, podejście drugie (22.12, `src/sentiment/distill.py`, notebook 11)**: Twitter-RoBERTa douczona na 190 tys. miękkich etykiet Qwen3 sprzed 2024 r. Najlepsza po 1. epoce, potem przeuczenie. Naśladuje LLM (korelacja 0,77 wobec 0,53), StockTwits AUC 0,765 wobec 0,701, ale F&G lepiej tylko w 1 z 4 korpusów → **odrzucony** według kryterium sprzed nauki; w warstwie tłumu zostaje Twitter-RoBERTa. H1 i H8 bez zmian.
- ⚠️ **Korekta wniosku o LLM (22.12)**: przewaga LLM nad RoBERTa w korelacji z F&G jest istotna tylko przed 05.2024 (Reddit +0,46, tweety +0,16, newsy +0,12), po dacie wiedzy modelu w żadnym korpusie. Możliwy przeciek; maskowanie częściowo to potwierdza (tweety, newsy), na Reddicie nie. Poprawione w notebooku 11, podsumowaniu i raporcie.
- ⏳ **Ręczne etykiety (22.12, `src/sentiment/human_labels.py`)**: aplikacja `data/labels/etykiety_aplikacja.html` (wygodniejsza) albo arkusz `data/labels/etykiety_reczne.xlsx` czeka na wypełnienie; plik pobrany z aplikacji (`etykiety_z_aplikacji.csv`) trzeba przenieść do `data/labels/`: 500 postów z Reddita i Bluesky od 05.2024 + 40 powtórek (zgodność z samym sobą). Reguła ustalona przed etykietowaniem: uczeń zastępuje Twitter-RoBERTa tylko, gdy przewaga ważonej korelacji z etykietami jest istotna (95% przedział powyżej 0), przy min. 400 ocenach i kappa ≥ 0,6. Po wypełnieniu: `python -m src.sentiment.human_labels evaluate`.
- ✅ **Dziura w cenie w środku szeregu (22.12)**: Yahoo nie ma 20.12.2026, a poprawka z 22.12 uzupełniała tylko koniec — zwrot z 21.12 obejmował 2 doby (także w repo prognoz). `src/market/price.py` uzupełnia teraz każdą dziurę od 08.2017. Wynik H8 bez zmian (ocena kończy się 19.12). **Dane lokalne odświeżyć przed następnym przeliczeniem.**
- ✅ **Część GPU (22.12, 20:18)**: LSTM, Chronos-2, dostrajanie, notebooki 04, 01, 00, raport. Turniej stabilny; warstwy ponad rynkiem przy 30 dniach z p 0,04 na granicę (Clark-West 0,056 i 0,048). Dostrajanie nadal bez trwałej poprawy. Wnioski 04 i teksty raportu zaktualizowane.
- ✅ **Porównanie pozostałych wyników po pełnym Reddicie (22.12)**: H5 silniejsza (dziennie p 0,003, ponad poziomami grup 0,0003; VaR 5% poza próbą teraz istotny, p 0,02; bez pozycji top traderów Binance nadal p 0,03 na pełnej próbie, od 2021 r. p 0,26). **H6 słabsza**: zmiana roli rozrzutu po ETF-ach nieistotna także dla 7 dni (p 0,10, było 0,03); tłum po ETF-ach t 1,7 (było 1,2) — „zamiana ról” była częściowo artefaktem luk w Reddicie. H4 bez większych zmian; H1 — posty już nie wyprzedzają Fear & Greed; H7 — Baa poprawia w 5 z 6 porównań. LLM, filtr botów, H3 bez zmian. Wnioski w notebookach 02, 03, 06–10 zaktualizowane. **Do omówienia z promotorem: H6.**
- ✅ **Funding Binance w Actions (22.12)**: API fapi.binance.com jest zablokowane z USA (451), a archiwum miesięczne pojawia się po końcu miesiąca, więc funding stał od 04.12. Teraz bieżący miesiąc jest odtwarzany z 1-minutowego indeksu premii (data.binance.vision, wzór Binance); test na 09–11.2026: korelacja dzienna 0,99. Przy okazji naprawiony błąd cache: miesiąc zapisany w trakcie nie był potem uzupełniany (`src/market/binance_futures.py`).
- ✅ **Projekt prerejestracji testu w przód** (`thesis/raport/preregistracja_prognoz_na_zywo.md`): test główny — ogon zależny od niezgody vs HAR + rynek, łączna strata FZ0, jednostronny DM, okres 22.12.2026–31.05.2027; reguła brakujących danych; lista źródeł z opóźnieniem. Test główny dopisany do `src/live/evaluate.py`. **Zatwierdzona 22.12**; kopia w repo prognoz jako `PREREJESTRACJA.md` (do wypchnięcia).
- ✅ **Łańcuch przeliczony na pełnym Reddicie (22.12)**: 14 kroków CPU + 9 notebooków w ok. 80 min. Jeden błąd: `src/risk/long_eval.py` — po `reindex` maska stresu miała typ object i `~` dawało −1/−2 zamiast negacji; dodane `.astype(bool)`, przeliczone. **Wynik główny H8 wzmocnił się**: po ETF-ach „skala + ogon” −2,1% łącznej straty (t = 2,30, p = 0,011, **Romano-Wolf p = 0,035**; było −1,8%, RW 0,057), niezgoda w przejściach reżimów −1,2% (RW 0,024; było 0,068), kształt ogona −2,0% (RW 0,069; było 0,080). Po poprawce istotne na 5%. Uwaga: zmiana to suma nowego sentymentu i 6 dodatkowych dni testu (n 1068 → 1074). Słabsza strona: w dniach stresu (DVOL > p80, n = 125) ogon zależny od warstw jest gorszy o 2,2% (p = 0,04; wcześniej +0,8%, n.i.), a sama skala z warstwami lepsza o 1,3%. Teksty wniosków w `src/risk/conclusions.py` i `src/summary/build_notebook.py` zaktualizowane. Kopia starych wyników: scratchpad `chain_old/`.
- ✅ **Poprawka przecinających się kwantyli (22.12)** w modelu „ogon zależny od niezgody” (`src/risk/var_es.py`, `_tail_quantiles`): osobne regresje kwantylowe dawały czasem VaR 1% łagodniejszy niż 5% (backtest: 0,55% dni dla 1 dnia, 0,7% dla 7 dni, 2,1–2,8% dla 30 dni; w prognozie na żywo 21.12 dla 7 dni). Teraz kwantyle są porządkowane (rearrangement, Chernozhukov i in., 2010). Przecięć: 0. Łączna strata: 1 dzień bez zmian, 7 i 30 dni minimalnie lepiej (np. 3,1607 → 3,1570); wynik główny H8 po ETF-ach bez zmian (t = 2,23, p = 0,013, Romano-Wolf p = 0,057). Przeliczone: var_es, var_es --multi, long_eval, notebook 05.
- ✅ **Pierwsza prognoza na czas (22.12):** wpis na 22.12 zapisany 01:41 UTC (1,7 h przed końcem okna; `stale: false`), kod `ff3c59b` (z poprawką kwantyli), 27 wierszy, przecięć VaR/ES: 0, łańcuch: 2 wpisy, OK. Uruchomiony ręcznie. **Sprostowanie (23.12):** GitHub nie pominął crona, tylko opóźnił go o ponad 6 h (06:47 i 07:56 UTC zamiast 00:17 i 01:47), więc sam harmonogram nie dałby ważnej prognozy. Poprawka: terminy co pół godziny 17:23–02:53 UTC i bramka `src/live/okno.sh` (liczy tylko przebieg, który ruszył 00:05–02:45 UTC); wypchnięte 23.12. **24.12: to nie wystarcza** — przez dobę GitHub uruchomił tylko 2 z kilkunastu terminów, oba poza oknem. Budzik z zewnątrz: `src/live/budzik_google.gs` (Google Apps Script; token użytkownika tylko w jego koncie Google). 🔧 Wcześniejszy ręczny przebieg nie zapisał nic: Yahoo tuż po północy UTC nie ma świecy za wczoraj, a ma niepełną dzisiejszą (po 20.12 od razu 22.12), więc panel gubił RV za 21.12. Poprawka w `src/market/price.py`: tylko zamknięte doby, brakujące dni z dziennej świecy BTCUSDT z API Binance (wolumen pusty; następnego dnia zastępuje go Yahoo). Dodatkowo `.gitattributes` (pliki prognoz bez zamiany końców linii przy checkout w Windows — inaczej lokalne `--verify` pokazywało fałszywe „USZKODZONY”).
- ✅ **Opcje Deribit i margin Bitfinex w Actions (22.12):** `deribit_options_sentiment.update_recent` (tylko brakujące dni z API historii Deribit, bez kilkugigabajtowego cache; dzień z API = dzień z cache co do bitu) i `bitfinex_margin.update_recent` (bieżący miesiąc). Przy okazji: miesiąc Bitfinex pobrany w trakcie nie uzupełniał się po zmianie miesiąca — naprawione. Powód: bez tego skład warstw w teście na żywo kurczył się po kilku dniach (wieloryby i instytucje schodziły do minimum 2 zmiennych). Wciąż nieświeże w Actions: funding Binance (archiwum miesięczne), CDD i udział LTH (BigQuery), przepływy ETF (Farside blokuje GitHuba), sentyment postów.
- ✅ **Przepływy ETF w Actions (22.12):** gdy Farside nie odpowiada, nowe dni z publicznego JSON-a DefiLlama (`etfs.llama.fi/flows`, dane z Farside, tylko suma). Zgodność na 738 wspólnych dniach: korelacja 1,0, jedna różnica 4,2 mln USD; DefiLlama pomija święta w USA (Farside: 0) — przy sumie 7 dni bez znaczenia. Lokalnie Farside zostaje głównym źródłem (rozbicie na fundusze).
- ✅ **Pliki danych z komputera w Actions (22.12):** pamięć podręczna Actions odtwarza `data/` z poprzedniego przebiegu i nadpisywała pliki wypchnięte do repo. Teraz workflow po odtworzeniu przywraca z repo pliki z listy `src/live/pinned_data.txt` (sentyment, GDELT, Trends, BigQuery, kalendarze) — to, czego Actions same nie odświeżają. Nowy sentyment (Reddit) trafia do testu na żywo od prognozy na 23.12 (wpis 22.12 jeszcze ze starym; rozróżnia je `git_head`).
- ✅ **Dłuższa ocena H8** (`src/risk/long_eval.py`, ok. 1 min na CPU): turniej zmienności z testem od 2021 r. (72 miesiące, stałe hiperparametry XGBoost), okresy stresu wyznaczone z góry (DVOL > 80. percentyl historii), łączna strata z trzech poziomów VaR, poprawka Romano-Wolfa.
  - Turniej 2021–2026: warstwy nie pomagają przy 1 i 7 dniach; przy 30 dniach w całym okresie **gorsze** od HAR + rynek (+9,9%, p = 0,10): przed ETF-ami +26% (p < 0,01), po ETF-ach −10% (p = 0,12). Wynik z notebooka 04 (warstwy najlepsze przy 30 dniach) to zjawisko okresu po ETF-ach. Romano-Wolf: nic istotnego.
  - VaR/ES: w całym okresie 2021–2026 brak efektu (Romano-Wolf p ≥ 0,4). Po ETF-ach łączna strata: ogon zależny od warstw −1,8% (p surowe 0,013, RW 0,057), niezgoda w przejściach reżimów −1,1% (RW 0,068), niezgoda w kształcie ogona −1,7% (RW 0,080). Czyli **istotne na 10% po poprawce, ale nie na 5%**.
  - Stres (123 dni, głównie 2021 i LUNA/FTX): warstwy w skali ryzyka obniżają stratę o 1,7%, a ogon zależny od niezgody ją podnosi (+2,5%) — model ogona przesadza w kryzysie. 🔧 Próbka stresu jest skupiona w kilku epizodach (HAC zaniża błąd); do sprawdzenia definicja względem ostatniego roku.

### Pomysły z `pomysly_i_notatki.md`, część III (23–24.12)

- ✅ **Pkt 20 — mocniejszy test na żywo.** (a) Kotwica w blockchainie Bitcoina: `src/live/anchor.py`, krok w workflow (awaria nie blokuje prognozy); wysyłane są tylko hashe. (b) OSF: do zrobienia przez Ciebie (konto). (c) Moc testu: 28% dla efektu historycznego przy 160 dniach, wpisana do prerejestracji. (d) ❌ Test sekwencyjny odrzucony po symulacji (`src/risk/sequential.py`): moc 5%. Zamiast tego zasada: jedna ocena główna po 31.05.2027.
- ✅ **Budzik Google Apps Script** (`src/live/budzik_google.gs`): w pierwszą noc (24.12) zapisał prognozę o 00:46 UTC, wszystkie źródła odpowiedziały.
- ❌ **Pkt 1 i 2 — inne źródła pozycji** (`src/market/positioning_alt.py`, `src/risk/positioning.py`): COIN-M ma proporcje największych traderów dopiero od 30.06.2026 (kolumny wcześniej puste; uwaga w notatkach o danych od 2022 r. była mylna). Miara z ETH nie zastępuje BTC: H8 −1,0% wobec −1,2% bez pozycji, H4 t = 1,6. Zależność od jednej miary zostaje ograniczeniem.
- ✅ **Pkt 3 i 4:** CFTC (fundusze lewarowane) i przepływy Coin Metrics Community już mamy w panelu; CFTC niczego nie dodaje w miejsce pozycji traderów. CoinGlass odpada (płatne).
- ✅ **Pkt 12 — silniejszy model bazowy** (`src/risk/stronger_base.py`): lepszy od HAR + rynek (−0,6%, p = 0,004), a nastroje dokładają do niego −1,7% po ETF-ach (p = 0,018).
- ❌ **Pkt 16 — niezgoda wewnątrz tłumu** (Reddit): nie pomaga w VaR/ES (+0,3%); po ETF-ach ma odwrotny znak dla zmienności (t = −2,4).
- ✅ **Pkt 6, 7, 8, 10 — mocniejsze testy** (`src/risk/eval_tools.py`): Murphy 92–98% progów na korzyść H8; fixed-b p = 0,016; test fluktuacji p = 0,21; w stresie nastroje szkodzą; ES modeli HAR zbyt ostrożny.
- ✅ **Anatomia H8** (`src/risk/anatomy.py`): wpływ każdej z 17 miar i dni, moc testu. Wynik w notebooku 12, sekcja 5. ✅ Placebo bez pozycji traderów: −1,2%, p = 0,028 (500 przesunięć), czyli sygnał zostaje bez tej miary. Najwięcej ważą CDD i premia Coinbase (brak każdej zabiera ponad połowę zysku).
- 🟡 **Pkt 11 — ryzyko z cen opcji** (`src/risk/option_tail.py`, gęstość Breedena-Litzenbergera z krótkich opcji): same opcje biją HAR + rynek po ETF-ach o 2,4% (p = 0,034) i dorównują H8. Test główny (nastroje ponad opcje w ogonie): −1,3%, p = 0,059, czyli minimalnie nie przechodzi. Po fakcie: średnia opcji i H8 lepsza od średniej opcji i HAR + rynek (p = 0,006). **Do omówienia z promotorem.** Dane opcyjne lokalnie do 13.12.2026.
- Wszystko w **notebooku 13** (`src/risk/build_robust_notebook.py`).
- ❌ **Pkt 9 — trzy horyzonty w jednym teście** (`src/risk/multi_horizon.py`): po ETF-ach średnio 0,0% (p = 0,49). H8 działa tylko na 1 dzień (−2,2%), nie na 7 (−0,1%) ani 30 dni (+2,3%).
- ❌ **Pkt 13 — GARCH-MIDAS** (`src/risk/garch_midas.py`): nastroje w wolnym składniku zmienności −0,1% (p = 0,39). Kolejna klasa modeli bez efektu.
- ❌ **Część II, pomysł 4 — napięcie między grupami** (`src/regimes/tension.py`, notebook 15; 24.12): autoenkoder na 17 miarach bez ceny; ogon zależny od nietypowości +0,05% wobec HAR + rynek (p = 0,60). Opisowo: najwyższa nietypowość na początku 2021 r. oraz w V 2022 (LUNA) i XI 2022 (FTX).
- ❌ **Część II, pomysł 1 — drugi model ocenia sygnał** (`src/risk/meta_label.py`, notebook 15; 24.12): AUC 0,48; −2,4 pkt % rocznie wobec stałej pozycji (p = 0,65). Nastroje nie pomagają wybrać momentu (różnica AUC 0,00).
- ⏳ **OSF (pkt 20b):** teksty do formularza w `thesis/raport/osf_do_wklejenia.md`.
- 🟡 **Pkt 5 — Polymarket** (`src/market/polymarket.py`, `src/risk/polymarket_test.py`, notebook 10, sekcja 6; 24.12): 460 dni, 4884 kontrakty na cenę BTC od 09.2025. Gracze oceniają szanse tak trafnie jak HAR + rynek (Brier −0,8%, p = 0,16); średnia obu lepsza od modelu (−0,7%, p = 0,010, pomocniczo). Kierunku nie znają (p = 0,98). Ceny co 12 h dla całej historii, co godzinę tylko dla ostatnich ok. 2 miesięcy.
- **Część IV, etapy 0–2 i część 3 (24.12).** Pełna tabela statusów: `pomysly_i_notatki.md`. Najważniejsze ustalenia:
  - ⚠️ **„Premia Coinbase” to po ETF-ach w praktyce kurs USDT** (korelacja 0,99). Oczyszczona zachowuje 68% wkładu, sam USDT 80%. Nie pisać o niej jako o popycie z USA. Pierwszy przebieg użył kursu USDT z Bitfinexu, który okazał się szumem (korelacja 0,09 z Coinbase); poprawione tego samego dnia.
  - ✅ **Sygnał wieku monet nie jest artefaktem przetasowań** (97% wkładu bez Mt. Gox, Coinbase i Binance; H8 −2,05%, p = 0,013).
  - ⚠️ **„Wiek monet + opcje” same nie wystarczają** (+0,1% po ETF-ach). Wcześniejsze −3,0% (notebook 14) dotyczyło dodania ich do pozostałych miar. Ważne dla rozmowy o przeformułowaniu H8.
  - ⚠️ **Rejestr testów:** po poprawce na 42 testy główne H8 nie przechodzi (q ok. 0,08), placebo H8 i H5 przechodzą.
  - ✅ H8 bije EVT-GARCH o 8,1%; ❌ szkoda w stresie potwierdzona losowaniem epizodów (+7,5%, przedział 1,8–18,2); bezpiecznik i kombinacja łagodzą problem, ale nie dają istotnej przewagi na całym okresie.
  - ❌ TimesFM 3.0 i Chronos-2: nastroje nie pomagają w VaR/ES (+0,03%), w prognozie zmienności TimesFM = Chronos-2.
  - Błąd złapany przed pełnym przebiegiem emocji: odpowiedź „fear” zaczyna się od jednoliterowego tokenu i była gubiona.
- 🟡 **Pkt 14 — conformal** (`src/risk/conformal.py`): naprawia kalibrację VaR i ES, ale nie obniża straty (+0,4%, p = 0,72). Zysk z nastrojów zostaje, gdy oba modele mają korektę (−2,1%, p = 0,015).
- 🟡 **Pkt 18a — transfer entropy** (`src/etf/transfer_entropy.py`, notebook 09): wzrost przepływu instytucje → tłum po ETF-ach nieistotny (p = 0,09); najsilniejsze przepływy idą od ceny do nastrojów.
- 🟡 **Pkt 19 — krzywa specyfikacji** (`src/risk/spec_curve.py`): 216 modeli × 3 daty × 4 miary = 2592 wyniki. 93% to poprawa, mediana −1,25%, p = 0,052, czyli test główny minimalnie nie przechodzi. Nasz model lepszy niż 98% z 216 wersji (łączna strata po 11.01.2024), więc −2,1% jest raczej zawyżone; rozsądny szacunek to ok. 1,2%. Bez postów wynik jest taki sam. **Do omówienia z promotorem.**
- ❌ **Pkt 2 pełny — H8 na Ethereum** (`src/market/eth.py`, `src/risk/eth_replication.py`, `eth_decomposition.py`, notebook 14): nie powtarza się (+1,0%, p = 0,90). Z miarami dostępnymi dla ETH efekt znika też na BTC (+0,4%); niosą go razem wiek monet i opcje (−3,0%, p = 0,016, analiza po wynikach). Opcji ETH nie pobieramy, bo same nie wystarczają nawet na BTC. **Do omówienia z promotorem:** H8 jako „wiek monet + rynek opcji”, tylko Bitcoin.
- ✅ **Pkt 17 — ChronoBERT** (`src/llm/chronobert.py`, notebook 11, sekcja 8): przecieku w prognozie zwrotu nie wykryto (różnica korelacji 0,012, p = 0,18). Pomocniczo: rocznik 2024 trochę lepiej wiąże nagłówki ze zwrotem tego samego dnia (p = 0,04).
- ❌ **Pkt 18b — narracje** (`src/text/narratives.py`, notebook 10, sekcja 5): 40 tematów nie poprawia prognozy zmienności (+0,2%, p = 0,78); tematy idą za zmiennością.
- ✅ **Wehikuł czasu** (`src/summary/time_machine.py` + `.html` → `thesis/raport/wehikul_czasu.html`): interaktywna strona na obronę i dla promotora, jeden plik bez internetu. Dla każdego dnia 2021–2026: nastroje grup, granica straty z nastrojami i bez, wynik; do tego gra przeciw modelowi. Po każdym przeliczeniu `var_es.parquet` uruchomić ponownie.
- 🔧 **Zostało z listy:** 15 (nowsze modele foundation), 5 (Polymarket).

---

### Sprawdzenie głównych wyników (26.12)

- ✅ **Niezależne powtórzenie H8, H5 i H3** (`src/summary/independent_check.py`): kod napisany od nowa, bez funkcji z projektu. H8: prognozy identyczne w 2181 dniach, −2,02% (p = 0,0059). H5: LR 13,76. H3: −0,57% na 10 pb (p < 0,001); pięć publikacji wypada o tej samej godzinie co inna, ale bez powtórzeń i z błędami grupowanymi wynik jest ten sam. Skrypt sprawdzający miał początkowo własny błąd (minus przed wartością logiczną w pandas), kod projektu był poprawny.
- ⚠️ **Kalibracja H5** (`src/regimes/h5_calibration.py`, reguła zapisana przed uruchomieniem): p = 0,001 z przesunięć, 0,004 z symulacji (999 prób w każdej). Obowiązuje 0,004, więc **H5 nie przechodzi już poprawki na 92 testy** (q ≈ 0,058); po BH zostają 4 testy zamiast 5. Kierunek i wielkość efektu bez zmian.
- **Druga osoba oceniająca:** 90 postów (części 1–3), osoba bez wiedzy o krypto. Odłożone do `data/labels/osoba_2`, nie wchodzą do wyniku głównego: 30 z 90 to „nie da się ocenić”, zgodność z odczytem kontrolnym kappa 0,34. Decyzja zapadła przed policzeniem wyników modeli. Główne etykiety robi autor.

---

### Kontrola danych i trzecia lista pomysłów (30.12)

- ✅ **Dane wejściowe H8 i H5 sprawdzone z innym źródłem albo policzone od nowa** (`src/summary/input_check.py`, 29 porównań): zgodne wszystkie poza jednym wyjaśnionym (pozycje największych traderów: 173 dni innego kontraktu; z surowymi plikami Binance zgodność pełna). Żadna miara nie wyprzedza swojej daty.
- ✅ **Coin Metrics poprawia przepływy na giełdy do ok. 10 dni wstecz** (`src/risk/flow_vintage.py`): na wartościach ostatecznych sprzed 10 dni H8 daje −2,2% (p = 0,009). Bez przepływów −3,3%, ale to obserwacja po fakcie, modelu nie zmieniamy. W teście na żywo model widzi wartości wstępne.
- ✅ **Dziury w premii Coinbase** (46 dni w latach 2025–2026, `src/risk/premium_gaps.py`): po uzupełnieniu −2,0% (p = 0,006). Panel zostaje bez zmian do zamrożenia danych (IV 2027).
- 🔎 **Wrażliwość H8 na zależność czasową i pojedynczy kwartał** (`src/risk/h8_block_sensitivity.py`): kołowy bootstrap z blokami 1, 5, 10, 20, 30 i 60 dni daje p = 0,008–0,013, a 95% przedziały pozostają poniżej zera. Po usunięciu każdego z 12 kwartałów poprawa pozostaje ujemna (najsłabszy efekt −1,39%). To diagnostyka stałych prognoz, nie nowy test prerejestrowany; raport: `thesis/raport/h8_block_sensitivity.md`.
- 🟡 **Zagadka północy** (`src/risk/midnight.py`, notebook 16): średnia z 24 godzin −0,6% (p = 0,12); północ minus reszta −0,9 pkt (p = 0,050 dwustronnie); bez pierwszej godziny doby zostaje 80% efektu; 10 najlepszych dni daje więcej niż całą przewagę. Pierwszy przebieg miał błąd w oznaczeniu doby (−1,0% o północy), wykryty przez porównanie z wcześniejszym wynikiem.
- ✅ **Konferencja prasowa Fed** (`src/meta_risk/fomc_presser.py`, notebook 07): typowy ruch 14:30–15:30 to 0,51% wobec 0,20% w zwykły dzień (p < 0,001). Kierunku kolejnego ruchu nie da się przewidzieć.
- 🔧 **Błąd w prognozach na żywo:** prognozy od 25.12 powstają bez premii Coinbase, bo Actions nie odświeżało cen godzinowych Binance (kończyły się na 20.12). Poprawka jest w `src/market/price_hourly.py`, `src/market/coinbase_premium.py` i `src/live/ci_update.py`; skopiowana do repo prognoz i opisana w obu prerejestracjach, czeka na wypchnięcie przez autora. Zapasowe źródło przepływów ETF (DefiLlama) przestało działać, a Farside blokuje serwery GitHuba.
- 🟡 **Drugi asystent (punkty 2, 6 i 21):** `src/risk/orderflow_risk.py`, `orderflow_robustness.py`. Średnia wielkość transakcji nie poprawia prognoz (test główny p = 0,63); kara L1 w ogonie osłabia H8 po ETF-ach (−1,6% zamiast −2,0%), ale zmniejsza szkodę w stresie. Nie jest jeszcze włączone do rejestru testów ani do notebooków.
- ✅ **Symulator krachu** (pomysł 33, trzecia zakładka w `wehikul_czasu.html`): pozycja z dźwignią 1–10× i cztery modele ryzyka. Przy dźwigni 5× i 30 dniach stała pozycja zostaje zamknięta w 20% startów, a pozycje pilnowane modelem w żadnym. Model z nastrojami i bez nich dają prawie to samo (strata ponad połowy depozytu: 9,6% i 9,2% startów), a w krachu FTX ten z nastrojami jest gorszy. Obliczenia strony powtórzone niezależnie w Pythonie: zgodne.
- ✅ **Sygnał czy szum** (pomysł 29, notebook 00): 21 z 92 testów ma p < 0,05, z przypadku byłoby ok. 5; ok. 2/3 pytań prawdopodobnie bez efektu. Testy są zależne, więc decyduje poprawka na ich liczbę.
- ✅ **Koszt a zysk modeli** (pomysł 42, `src/summary/compute_cost.py`, notebook 00): regresja z rynkiem i nastrojami to ok. 1 s procesora i 14–29% zysku nad HAR; dostrojony Chronos-2 to ok. 27 min karty i 5–11%. Tabela hipotez w notebooku 00 zaktualizowana.
- ✅ **Mechanizm H8** (pomysły 6 i 7, `src/risk/when_wins.py`, notebook 16, opis bez testów): cała różnica między okresem przed ETF-ami i po nich leży w dniach dużych strat (z −1,8 na +1,3 pkt); w zwykłe dni bilans jest taki sam. Po ETF-ach H8 ostrzegała mocniej w 36 z 63 takich dni, wcześniej w 24 z 56. Nie da się z góry wskazać, kiedy wygra.
- ✅ **Dlaczego Binance działa, a OKX nie** (pomysł 5, `src/risk/positioning_audit.py`, notebook 16, opis bez testów): giełdy mierzą co innego (20% i 5% kont; rozrzut 0,27 i 0,04). Sygnał z Binance jest wolny: opóźniony o 3 dni daje −1,96%, o 30 dni −1,65%, bez tej miary −1,39%.
- ✅ **BTC i giełda w krachach** (pomysł 23, `src/macro/tail_dependence.py`, notebook 08, opis bez testów): wspólnych skrajnych spadków z S&P 500 jest 17% (2017–2019), 25% (do ETF-ów) i 35% (po ETF-ach); większość wzrostu tłumaczy zwykła korelacja.
- ✅ **Mapa 92 testów** (pomysł 41, `src/summary/test_map.py`, `thesis/raport/mapa_testow.html`): jedna strona z filtrem, opisem każdego testu i wynikiem po poprawkach. Czyta rejestr, więc po jego zmianie wystarczy ją zbudować ponownie. Nieopublikowana.
- ✅ **Reakcja w sekundach** (pomysł 10, `src/meta_risk/reaction_speed.py`, notebook 07, opis bez testów): 287 publikacji CPI, NFP i FOMC na świecach 1 s. Po ETF-ach pierwszy skok po CPI i NFP przychodzi w ciągu 5 s w 94% przypadków, a po 10 s dokonane jest 43% i 32% ruchu z kwadransa. **Przełom był w 2022 r. (inflacja), a nie po ETF-ach**; samo porównanie „przed i po ETF-ach” dałoby mylny wniosek.
- ✅ **Mapa falkowa niezgody i zmienności** (pomysł 28, `src/divergence/wavelets.py`, notebook 02, opis bez testów): silny związek niezgody ze zmiennością zajmuje 3–12% mapy, a z przypadku byłoby ok. 5%. Nastrój tłumu: 14% przed ETF-ami i 20% po nich w cyklach 16–64 dni. Mapa nie wzmacnia H4.
- ✅ **Luka w pozycjach największych traderów** (`src/risk/positioning_gap.py`, notebook 16, opis): Binance nie podaje ich przez 315 dni (prawie cały 2022 r.). To nie tłumaczy słabego H8 przed ETF-ami: w dniach z miarą strata też jest wyższa (+0,96%), w 2021 r. o 2,34%.
- ✅ **Przed zapowiedzianymi wydarzeniami** (pomysły 11 i 12, `src/meta_risk/scheduled_events.py`, notebook 07, opis bez testów): brak dryfu przed Fed ponad zwykły tydzień (+0,35 pp, −0,53 do +1,17), brak przecieku w ostatnim kwadransie, wygasanie opcji bez wpływu na zmienność.
- ✅ **Ton postów odświeżony do 30.12** (Bluesky; Reddit do 17.12, archiwum ma awarię). Historia sprzed grudnia bez zmian. Panelu pracy nie przebudowano.
- ✅ **Raport stanu testu na żywo** (pomysł 30, `python -m src.live.status`): kompletność, świeżość danych, łańcuch i dowody, celowo bez wyników modeli.
- ⚠️ **Benchmark godzinowy** (`src/hourly`, kod innej osoby, zmiany drugiego asystenta): wybór progu na walidacji jest słuszny, ale zwroty nadal są zawyżone przez nakładające się pozycje (XGBoost: 19 sygnałów w 6 dniach; przy jednej pozycji naraz 5 transakcji i +7,2% zamiast +13,75%). Model przewiduje zmienność, nie kierunek (AUC kierunku 0,49). Do pracy nie bierzemy zwrotów z tego benchmarku.

---

### Pomysły z części IV i z drugiej listy (24.12)

Pełna tabela wyników: `pomysly_i_notatki.md` (część IV) i `pomysly_i_notatki_2.md`. Najważniejsze:

- ⚠️ **H8 zależy od godziny końca doby** (`src/risk/measure_checks.py`, notebook 16): średnio dla 12 godzin −0,7% (p = 0,13), istotnie tylko o północy UTC (−2,1%). Doba nowojorska: −0,5% (p = 0,14). Wpisane do wniosków notebooków 05, 00 i raportu. Decyzja o sformułowaniu H8 z promotorem powinna to uwzględniać.
- ⚠️ **Pozycje największych traderów z OKX nie powtarzają sygnału z Binance** (`src/market/positioning_multi.py`, `src/risk/positioning_okx.py`): 0,0% (p = 0,53), korelacja −0,3; w H4 też bez efektu. OKX ma darmową historię tej miary od 22.03.2024, Bybit proporcje wszystkich kont od 08.2020.
- ✅ **Shapley, 850 koalicji** (`src/risk/xper.py`): premia Coinbase −1,2 pkt, pozycje wszystkich kont na Binance −0,9; wieloryby razem 0,1, ton postów +0,1. CDD działa tylko w komplecie (−0,1).
- ✅ **CDD w pasmach wieku z BigQuery** (`src/market/bigquery_age.py`, 468,7 GB; zużycie w grudniu ok. 931 z 1000 GB, więc do 1.01 bez dużych zapytań): młode monety niosą sygnał tak jak stare.
- ✅ **H3 z prawdziwym zaskoczeniem** (`src/events/kalshi.py`, `kalshi_test.py`, notebook 07): CPI wyższe od oczekiwań rynku Kalshi o 1 odch. std obniża cenę o 0,81% w 15 minut (p = 0,028); placebo czyste. ❌ Płynność przed publikacją nie tłumaczy silniejszej reakcji w bessie (p = 0,82).
- ✅ **Cztery sprawdzenia H8** (`src/risk/model_variants.py`): efekt tylko w lewym ogonie (prawy +0,4%, różnica p = 0,03); VaR i ES uczone razem usuwają szkodę w stresie, ale na całym okresie bez istotności (p = 0,15); kalibracja DVOL na przyszłości nieszkodliwa; osobny kurs USDT nic nie dodaje.
- ✅ **Rejestr testów** (`src/summary/test_registry.py`): 92 testy główne, 21 z p < 0,05, po BH 4, po BY 3. Test główny H8 tuż za granicą globalnej korekty (q_BH = 0,062; q_BY = 0,317). Skrót liczb z rejestru powstaje poleceniem `python -m src.summary.evidence_summary` w `thesis/raport/synteza_dowodow.md`; wynik negatywny ma osobną tabelę (`negative_results.py`).
- ✅ **Dokumentacja:** karta danych, karta modelu, odtwarzanie jednym poleceniem (`src/reproduce.py`; pełny przebieg od zera jeszcze nie uruchomiony), sumy kontrolne 62 plików.
- ⚠️ **Błędy w cenach Yahoo** (`src/risk/price_source.py`, `price_recheck.py`, notebook 16): 175 dni od 2018 r. z ceną niezgodną z Binance i Coinbase, 171 z nich sprzed 2024 r. H8 po ETF-ach: Yahoo −2,1% (p = 0,011), poprawione dni −1,7% (p = 0,026), wszystko z Binance −1,1% (p = 0,073; test główny niezaliczony). H4 i H5 bez zmian. Autor zdecydował o poprawieniu cen w całej pracy (niżej).
- ✅ **Prawdziwe daty publikacji** (`src/risk/publication_lags.py`): raporty CFTC po zamknięciach rządu USA wchodziły do panelu do 47 dni za wcześnie. Po poprawce H8 −2,5% (p = 0,015); razem z ceną z Binance −1,7% (p = 0,036, pomocniczo).
- ❌ **Okna 8-godzinne** (`src/risk/intraday_windows.py`): +0,8% (p = 0,85). ❌ **Uwaga na X** (`src/textinfo/x_attention.py`, notebook 10): nie zapowiada zmienności (t = 0,2).
- ✅ **Najgorsze dni** (`src/risk/crises.py`): VaR 1% przebity w 6 z 12 epizodów (HAR + rynek), 8 (H8), 10 (GARCH-t), 11 (symulacja historyczna).
- ✅ **Do obrony:** `thesis/raport/pytania_recenzenta.md`; liczby do LaTeXa z `src/summary/export_latex.py`.
- ✅ **Kolejka GPU zrobiona (24.12):** emocje i przekonania o krachu (❌), LSTM z 20 ziarnami, wektory postów (❌), DAPT (❌ — trzecie podejście do własnego modelu sentymentu odrzucone według kryterium), udział tekstów AI (prawie nie widać), Farcaster (❌ — ton nie zapowiada zwrotu, p = 0,57, a liczba wpisów zmienności, p = 0,24).

### Druga lista pomysłów: notebook 17 (24.12)

- ❌ **Opcje poprawione o wiek monet i premię Coinbase** (`src/risk/entropy_pooling.py`): −1,4% (p = 0,057), tuż za progiem.
- ❌ **Kupowanie opcji put na alarm H8** (`put_hedge.py`): +1,2 pkt wobec alarmu rynku (p = 0,17). ❌ **Dźwignia** (`leverage.py`): nic nie dodaje do H8 ani H5.
- 🟡 **Solana** (`sol_replication.py`): nastroje z Bitcoina −1,2% (p = 0,15); własne −1,3% (p = 0,041 po poprawce Holma), ale wynik jest kruchy.
- ✅ **Skąd wysoki Sharpe modeli godzinowych** (`leakage_ablation.py`): wystarczą błędy oceny; po ich usunięciu −0,08% na transakcję (p = 0,76).
- ❌ **Treść wiadomości oceniona przez LLM** (`src/meta_risk/llm_direction.py`, 13 485 wiadomości): nie zapowiada zwrotu w 15 minut (p = 0,87). Cena rusza się zgodnie z treścią przed wiadomością (p < 0,001). `who_first.py`: Walter Bloomberg pierwszy w 84% wspólnych wiadomości.
- 🟡 **Przeciek w LLM na czterech modelach** (`src/llm/cutoffs.py`, notebook 11): nie rozstrzyga. Zgodność z Fear & Greed po dacie wiedzy nie spada istotnie (p = 0,36), ale kontrola metody nie wyszła (p = 0,27), bo małe modele nie znają cen z lat przed deklarowaną datą.
- 🔧 Notebook 01 przeliczony na poprawionych cenach; opisy poprawione (poprawa prognozy zmienności w XGBoost z 4% na 0,3%).

### H8 w wersji 2 (24–25.12, za zgodą autora)
- Osobny model w prognozach na żywo, obok wersji 1: średnia H8 i opcji z poglądem, bez nastrojów w stresie, z zamiennikiem udziału starych monet. Reguły zamrożone przed policzeniem (`src/live/h8v2.py`), osobna prerejestracja (`thesis/raport/preregistracja_h8v2.md`), test główny raz, po 31.12.2028.
- Historia (tylko orientacyjnie, składniki wybrane po wynikach): po ETF-ach −1,68% wobec tej samej średniej bez nastrojów (p = 0,009) i −0,36% wobec wersji 1 (p = 0,21). Do rejestru testów głównych jej nie wpisujemy, bo nie jest to niezależny test.

### Poprawione ceny i daty CFTC, przeliczenie całości (24.12, za zgodą autora)

- ✅ **`src/market/corrections.py`:** 188 zamknięć Yahoo zastąpionych ceną z Coinbase skorygowaną o zwykłą różnicę, 1 brakujący dzień z Binance, prawdziwe daty publikacji raportów CFTC. Reguła nie korzysta z wyników modeli. Test na żywo zostaje na Yahoo, zgodnie z prerejestracją.
- ✅ **Przeliczone wszystko** oprócz dostrajania Chronos-2 (kilka godzin; cel pochodzi z Binance, nie z Yahoo).
- **Zmienione werdykty:** H8 na cenach z Binance p 0,073 → 0,022; nastroje ponad opcje 0,058 → 0,024; cały lewy ogon 0,052 → 0,025; nastroje ponad rynek w samym ogonie 0,028 → **0,055 (już nie przechodzi)**. H8 główna: −2,1% → −2,0%, p 0,011 → 0,006.
- **H5 słabsza poza próbą:** cały okres p 0,01 → 0,83, przewaga tylko po ETF-ach (−4,6%, p = 0,002).
- 🔧 **Błąd numeryczny w `src/regimes/markov.py`:** przy ogromnej liczbie stopni swobody rozkład t dawał fałszywą wiarygodność (3 ze 120 estymacji w ocenie poza próbą). Poprawione, modele reżimów i wszystko, co z nich korzysta, przeliczone. Model z niezgodą się nie zmienił.


## 3. Co zrobił Gemini

| Element | Pliki | Ocena |
|---|---|---|
| **Własny model sentymentu krypto** (obowiązkowe) | `src/sentiment/custom_crypto.py`, `models/crypto_sentiment/`, `reports/custom_crypto_nlp_report.md` | 🟡 Na StockTwits AUC 0,90 (bazowy RoBERTa 0,70), ale na naszych korpusach w ocenie rynkowej **nie lepszy** od Twitter-RoBERTa: tweety ≈ remis, Bluesky 0,53 vs 0,61, Hacker News 0,27 vs 0,38, Reddit lepiej (0,16 vs 0,05). Podział „czasowy” StockTwits to tylko podział kolejnościowy (brak dat). Wszystkie tweety ocenione 20.12 o 01:02. |
| **H3: reakcje na zdarzenia** (notebook 07) | `src/meta_risk/event_shock.py`, `event_conclusions.py`, `build_notebook.py` | ✅ Dobra metodologia: kontrola tej samej godziny ET tydzień wcześniej, placebo, okno przed zdarzeniem. Asymetrię i wpisy z Telegrama i Bluesky dołożył Claude (sekcje 4–5). |
| **Wpływowe konta** | `src/events/influencers.py` (Strategy 8-K z SEC, Musk, Trump z Kaggle) | ✅ Legalne źródła. Wynik: 8-K daje mały efekt, Musk i Trump żadnego. |
| **X: konta, API, webhooki** | `src/events/x_accounts.py`, `x_scraper.py`, `x_webhooks.py` | 🟡 `x_scraper.py` przepisany na **oficjalne płatne API X v2** (bez scrapingu, linia `twikit` usunięta z `requirements.txt`). Danych z X praktycznie nie ma (tylko `x_state.sqlite`), bo API kosztuje. Na razie poza pracą. |
| **Pakiet meta_risk** (godzinowy) | `src/meta_risk/` (features, models, run, shadow_judge, live_dashboard), `reports/meta_risk_report.md`, `reports/live_dashboard.html` | 🟡 Konformalna prognoza RV 24h (R² ≈ 0,48, pokrycie 89%) i klasyfikator wybicia zmienności (AUC 0,75) wyglądają ciekawie. **Alokator portfela w teście przegrywa z kup-i-trzymaj o 5,9 pp.** Dane godzinowe to inny poziom niż reszta pracy; do decyzji, czy to aneks, czy poza pracą. |
| Notatki o wiarygodności | `pomysly_i_notatki.md` | ✅ Trafne uwagi o przecieku w `src/hourly` (kod innego zespołu — nie ruszamy). |
| Pobieranie Reddita | `src/text/reddit.py` | ✅ Zakończone 20.12: r/Bitcoin, r/CryptoCurrency, r/BitcoinMarkets, 2012–2026, 3,55 mln postów, bez luk; boty przeliczone 20.12 12:10. ✅ Sentyment RoBERTa (z botami i bez) policzony od nowa (180/180 miesięcy); stare oceny w `data/processed/nlp/_old_reddit_20261220/`. ✅ 22.12: indeks łączny i panel przebudowane — `snt_reddit` 4474 dni (było 441), `snt_social` bez luk od 2014; warstwa tłumu: korelacja ze starą 0,96, rozrzut warstw 0,98 (2018: 0,86), wieloryby i instytucje bez zmian. ✅ Łańcuch CPU przeliczony 22.12 i GPU. |
| Testy | `tests/` | ✅ |

---

## 4. Co wyszło źle lub słabo — do dalszej pracy

Kolejność według wagi dla obrony pracy.

1. **🔧 Sygnał niezgody zależy od jednej miary (top_pos_ls, Binance, od 2021 r.).** To najpoważniejsza słabość: dotyczy H4, H5, H6 i części H8.
   *Co zrobić:* zbudować warstwę pozycjonowania dużych graczy z kilku źródeł (top traderzy OKX i Bybit, CME COT, skew opcji, pozycje w ETF-ach) i sprawdzić, czy sygnał się powtarza. Jeśli nie, uczciwie przedstawić to jako ograniczenie. **Decyzja z promotorem.**
2. **🔧 Efekty w H8 są małe (1–2%) i nie przechodzą poprawki na wielokrotne porównania.**
   *Co zrobić:* jeden z góry wybrany test główny (np. ES 2,5% po ETF-ach) plus test SPA Hansena lub poprawka Romano-Wolfa dla rodziny porównań. Dołożyć nowe źródła informacji: sentyment LLM i własny model.
3. **❌ Dostrojenie Chronos-2 nie pomaga.** Wynik negatywny jest uczciwy i opisany. Opcjonalnie: porównanie z TimesFM albo dostrajanie na wielu kryptowalutach naraz (więcej danych). Niski priorytet.
4. **🔧 Własny model sentymentu nie jest lepszy od gotowego.**
   *Co zrobić:* douczyć go na etykietach z LLM na **naszych** korpusach z datami (destylacja), z prawdziwym podziałem czasowym, i dopiero wtedy test rynkowy oraz ponowny test H1/H8. To łączy dwa punkty obowiązkowe.
5. **🔧 Luka w postach 2020–2023 i zmiana źródła (tweety → Bluesky) między nauką a testem.** To psuje H1 i część turnieju.
   *Co zrobić:* po pobraniu Reddita jedno spójne źródło na cały okres, potem przeliczenie całego łańcucha.
6. **✅ H3 asymetria zrobiona** (`src/meta_risk/asymmetry.py`, sekcja 5 notebooka 07; rentowność 2Y z Departamentu Skarbu USA, bo FRED zwraca teraz 403). 🔧 Do rozważenia: śróddzienna miara zaskoczenia (kontrakty na stopy) zamiast dziennej zmiany 2Y; uwaga: `src/market/macro.py` też pobiera z FRED, więc przy następnym odświeżeniu danych makro trzeba sprawdzić, czy FRED działa. Przepływy na giełdy częściowo pokryte przelewami Whale Alert (słaby efekt). Kategorie wpisów z Telegrama i Bluesky są regułami słownikowymi; po klasyfikacji LLM warto je zastąpić etykietami LLM (i dodać kierunek wiadomości: dobra/zła dla BTC).
   *Co zrobić:* zaskoczenie względem konsensusu (CPI, NFP) i podział dodatnie/ujemne; przepływy na giełdy w oknie ±24 h.
7. **🟡 H2: za mało przejść reżimów (6–9)**, żeby test tonu miał moc. *Co zrobić:* tygodniowe reżimy lub zdarzenia przekroczenia progu zmienności zamiast przejść MS-GARCH.
8. **🟡 H6 słaba (Chow p = 0,45, sup-Wald p ≈ 0,1).** Raczej opisać jako „słabe potwierdzenie” niż dalej szukać istotności.
9. **🟡 Uwaga i ton GDELT szkodzą w turnieju** (przesunięcie poziomu tonu w teście). *Co zrobić:* standaryzacja krocząca tonu lub zmiany zamiast poziomów.
10. **🔧 Dane on-chain wielorybów są zaszumione** (reszta wracająca do nadawcy, przelewy wewnątrz giełd). Filtr adresów giełd wzmocniłby warstwę wielorybów.
11. **🔧 H8 słabnie przy dłuższej ocenie** (patrz wyżej): efekt nastrojów i reżimów jest ograniczony do okresu po ETF-ach i nie przechodzi poprawki na 5%. *Co zrobić:* (a) potraktować H8 jako hipotezę o erze instytucjonalnej i sformułować to wprost; (b) wzmocnić warstwę pozycjonowania (Bybit, OKX, CME), bo to ona niesie sygnał; (c) test w przód do 06.2027 jako niezależne potwierdzenie; (d) ograniczyć model ogona w okresach stresu (słabsze dopasowanie kwantyla, gdy zmienność implikowana jest wysoka).
12. **✅ FRED blokuje pobieranie bez klucza (403)** — rozwiązane darmowym `FRED_API_KEY` w `.env` (20.12). Kurs USD/KRW w `src/market/kimchi_premium.py` też idzie już przez API z kluczem.
13. **Organizacja pracy:** na karcie graficznej (12 GB) ma działać **jedno zadanie naraz**. Dwa procesy naraz przelewają pamięć do RAM-u i oba stają (tak było 19/20.12: Gemini i Chronos).

---

## 5. Plan dalej

| Kiedy | Zadanie | Dlaczego |
|---|---|---|
| ✅ 20.12 | Klasyfikacja LLM → analiza → wnioski → notebook 11 | punkt obowiązkowy: LLM i test przecieku |
| ✅ 22.12 | Sentyment Reddita (RoBERTa, z botami i bez) → panel | spójne źródło postów |
| ✅ 22.12 | Przeliczenie łańcucha CPU na nowym panelu (reżimy, turniej bez GPU, VaR/ES, makro, ETF, teksty, zdarzenia, notebooki 02, 03, 05–11) + ten sam sentyment w repo prognoz | zmiana warstwy tłumu (korelacja 0,96) |
| ✅ 22.12 | GPU: `src.forecast.deep`, `src.forecast.finetune --final`, notebooki 04, 01, 00 i raport dla promotora | zrobione 20:18 |
| ✅ 22.12 | Własny model sentymentu douczony na etykietach LLM (destylacja), podział czasowy, test rynkowy | punkt obowiązkowy; zrobione, model odrzucony według kryterium |
| I 2027 | Ręczne etykiety ok. 500 postów z naszych korpusów (Ty): RoBERTa, uczeń i LLM na tych samych tekstach | jedyna miara jakości sentymentu niezależna od rynku |
| ✅ 24.12 | Poprawione ceny i daty CFTC, przeliczenie całości | błędy w Yahoo |
| I 2027 | **Decyzja z promotorem: warstwa pozycjonowania dużych graczy** — przebudowa albo ograniczenie | największa słabość wyniku |
| I 2027 | H3: etykiety LLM dla wpisów (kierunek wiadomości) zamiast reguł słownikowych | doprecyzowanie H3 |
| II 2027 | H8 ostatecznie: nowe źródła sentymentu w VaR/ES, test główny + poprawka na wielokrotne porównania | hipoteza główna |
| II 2027 | Decyzja o pakiecie meta_risk (aneks czy poza pracą) | zakres pracy |
| III 2027 | H2 z inną definicją reżimów; opcjonalnie TimesFM, ETH (na razie pominięte) | domknięcie hipotez pobocznych |
| IV 2027 | Zamrożenie danych, ostateczne przeliczenie, testy odporności | |
| V–VI 2027 | Tekst pracy, SLR, poprawki | |

---

## 6. Do zacommitowania (robisz sam)

**Stan na 25.12.2026:** wcześniejsze punkty są zacommitowane; nowe to poprawione ceny, druga lista pomysłów, H8 w wersji 2 i teksty. Katalogu `models/` nie commitujemy (da się odtworzyć).

1. `src/divergence/index.py` (poprawka danych) + notebooki 02, 03, `src/divergence/conclusions.py`, `src/regimes/conclusions.py`
2. `src/etf/` + notebook 09
3. `src/risk/robust_layers.py`, `src/risk/build_notebook.py`, `src/risk/conclusions.py` + notebook 05
4. `src/macro/` + notebook 08; `src/textinfo/` + notebook 10
5. `src/forecast/finetune.py`, `build_notebook.py`, `conclusions.py` + notebook 04; `requirements.txt` (linia `peft`)
6. `src/summary/` + notebook 00 + `thesis/raport/stan_projektu.html` + ten plik
7. `src/llm/` (w tym `conclusions.py`, poprawki w `classify.py` i `analysis.py`) + notebook 11 (`feat(llm): LLM jako klasyfikator sentymentu i test przecieku`)
8. Pliki Gemini (`src/sentiment/custom_crypto.py`, `src/meta_risk/`, `src/events/*`, `tests/`, raporty, notebook 07): commitujesz po przejrzeniu, osobno.
9. Wpisy bez kosztów: `src/events/bluesky_live.py`, `src/events/telegram_channels.py`, `src/text/x_cashtags.py`, `.gitignore` (`*.session`), `requirements.txt` (linia `telethon`). **Nie commituj** `data/raw/events/telegram.session` (jest w `.gitignore`).
11. Prognozy na żywo i dłuższa ocena: `src/live/`, `src/risk/long_eval.py`, `src/market/macro.py` i `src/market/kimchi_premium.py` (FRED z kluczem i odporność na błąd), `.gitignore` (`reports/live/run.log`), `reports/live/` (prognozy i łańcuch hashy — commitować po każdych kilku dniach, to zewnętrzny znacznik czasu).
13. Poprawka kwantyli H8: `src/risk/var_es.py` + notebook 05 (`fix(risk): uporządkowanie kwantyli w modelu ogona zależnego od niezgody`); ten sam plik wypchnąć do prywatnego repo prognoz.
14. Cena z zamkniętych dni: `src/market/price.py`, `src/live/export_repo.py`, `src/live/repo_template/gitattributes.txt` (`fix(market): cena BTC tylko z zamkniętych dni UTC, brakujące dni z Binance`); w prywatnym repo już wypchnięte (`ff3c59b`).
15. Opcje Deribit i Bitfinex w Actions: `src/market/deribit_options_sentiment.py`, `src/market/bitfinex_margin.py`, `src/live/ci_update.py` (`feat(live): opcje Deribit i margin Bitfinex w codziennym odświeżaniu`); te same pliki wypchnąć do prywatnego repo.
16. Przepływy ETF z DefiLlama jako zapas: `src/market/etf_flows.py` (`feat(market): zapasowe źródło przepływów ETF (DefiLlama)`); ten sam plik wypchnąć do prywatnego repo.
17. Panel z nowym Redditem i pliki z repo w Actions: `src/live/pinned_data.txt`, `src/live/repo_template/live_forecast.yml` (`feat(live): pliki danych z repo mają pierwszeństwo przed pamięcią podręczną`); w prywatnym repo dodatkowo `data/raw/sentiment/nlp_daily*.parquet`.
18. Łańcuch na pełnym Reddicie: `data/processed/...` (wyniki), `src/risk/long_eval.py` (maska bool), `src/{divergence,regimes,risk,etf,macro,textinfo}/conclusions.py`, `src/text/bots_conclusions.py`, `src/meta_risk/event_conclusions.py`, `src/summary/build_notebook.py`, notebooki 02, 03, 05–11 (`chore: przeliczenie analiz na sentymencie z pełnego Reddita; fix(risk): maska stresu jako bool`).
19. Funding Binance bez API: `src/market/binance_futures.py` (`fix(market): funding Binance z indeksu premii, gdy API niedostępne; uzupełnianie miesiąca z cache`); w prywatnym repo ten sam plik (skopiowany, do wypchnięcia).
20. Prerejestracja: `thesis/raport/preregistracja_prognoz_na_zywo.md`, `src/live/evaluate.py` (`docs(live): prerejestracja testu w przód H8 i test główny w ocenie`); w prywatnym repo `src/live/evaluate.py` (skopiowany) + `PREREJESTRACJA.md`.
21. Dziury w cenie: `src/market/price.py` (`fix(market): brakujące dni ceny także w środku szeregu`); w prywatnym repo ten sam plik i dopisek w `PREREJESTRACJA.md`.
22. H8 pod lupą: `src/risk/{placebo,council,build_council_notebook,council_conclusions}.py`, notebook 12 (`feat(risk): placebo nastrojów, rada ekspertów i samokorygujący się VaR`).
23. Teksty po przeliczeniu: `src/forecast/conclusions.py`, `src/macro/conclusions.py`, `src/summary/{report,build_notebook}.py`, notebooki 00, 01, 04, raport (`docs: wnioski i raport po przeliczeniu na pełnym Reddicie`).
24. Metody innych autorów: `src/risk/literature.py`, `src/risk/tail_control.py`, `thesis/raport/porownanie_z_literatura.md` (`feat(risk): GAS, ES-CAViaR i lasy kwantylowe z nastrojami; kontrola ogona rynkowego`).
25. Własny model sentymentu i korekta LLM: `src/sentiment/distill.py`, `src/llm/{analysis,build_notebook,conclusions}.py`, `src/summary/{build_notebook,report}.py`, `.gitignore`, notebooki 00 i 11, raport (`feat(nlp): destylacja LLM do małego modelu; walidacja LLM przed i po dacie wiedzy`).
26. Ręczne etykiety: `src/sentiment/human_labels.py`, `src/sentiment/label_app.html`, `.gitignore`, po wypełnieniu `data/labels/etykiety_reczne.csv` (`feat(nlp): arkusz i ocena ręcznych etykiet postów`). Najlepiej zacommitować PRZED etykietowaniem, żeby data reguły była widoczna w historii.
12. GitHub Actions dla prognoz na żywo: `src/live/ci_update.py`, `src/live/export_repo.py`, `src/live/repo_template/`, `src/live/forecast.py`, `src/market/binance_klines.py`, `src/market/blockchain_com.py` (`feat(live): prognozy na żywo w GitHub Actions`).
10. H3 z Telegramem, Bluesky i asymetrią: `src/meta_risk/social_shock.py`, `src/meta_risk/asymmetry.py`, `src/meta_risk/build_notebook.py`, `src/meta_risk/event_conclusions.py` + notebook 07 (`feat(events): H3 - asymetria reakcji i wpisy z Telegrama i Bluesky`).
27. Anatomia H8, etapy 0–3 z listy pomysłów: `src/risk/anatomy.py`, `positioning.py`, `stronger_base.py`, `eval_tools.py`, `option_tail.py`, `multi_horizon.py`, `garch_midas.py`, `conformal.py`, `spec_curve.py`, `sequential.py`, `robust_conclusions.py`, `build_robust_notebook.py`, `src/market/positioning_alt.py`, `notebooks/praca_12*`, `notebooks/praca_13*` (`feat(risk): odporność H8 - silniejszy model bazowy, inne źródła pozycji, testy fluktuacji i Murphy'ego`).
28. Test na żywo: `src/live/anchor.py`, `okno.sh`, `budzik_google.gs`, `evaluate.py`, `repo_template/`, `export_repo.py`, prerejestracja (`feat(live): budzik, kotwica w Bitcoinie, jedna ocena główna`).
29. BigQuery taniej: `src/market/bigquery_onchain.py` (`perf: dopisywanie danych on-chain w dwóch krokach, ok. 114 zamiast 468 GB`).
32. Ethereum: `src/market/eth.py`, `src/risk/{eth_replication,eth_decomposition,build_eth_notebook}.py`, `notebooks/praca_14*` (`feat(risk): powtórzenie H8 na Ethereum`).
31. Teksty: `src/llm/chronobert.py`, `src/llm/{build_notebook,conclusions}.py`, `src/text/narratives.py`, `src/textinfo/{build_notebook,conclusions}.py`, `src/etf/{transfer_entropy,build_notebook,conclusions}.py`, notebooki 09, 10, 11 (`feat(nlp): ChronoBERT, narracje i transfer entropy`).
30. Wehikuł czasu: `src/summary/time_machine.py`, `src/summary/time_machine.html`, `thesis/raport/wehikul_czasu.html` (`feat(summary): interaktywny wehikuł czasu - nastroje, VaR i gra przeciw modelowi`).
