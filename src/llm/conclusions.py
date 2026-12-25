"""Wnioski do notebooka 11 (LLM jako klasyfikator, test przecieku, sprawdzenie filtra botów).

Liczby z data/processed/llm/res_*.csv (python -m src.llm.analysis, stan 20.12.2026).
"""

TEXT = """**W skrócie:** LLM (Qwen3-4B) lepiej niż Twitter-RoBERTa odczytuje nastawienie autora wpisu (StockTwits: AUC 0,80 wobec 0,70), ale jego **przewaga w zgodności z Fear & Greed istnieje tylko przed datą wiedzy modelu**. **Nie przewiduje zwrotów ani zmienności** — wynik H1 się nie zmienia. **Przecieku nie wykryto na poziomie istotności:** bez tekstu model nie zna tygodniowego kierunku ceny, a teksty oryginalne nie przewidują przyszłości lepiej niż zamaskowane (t = 1,6 przed datą wiedzy, −0,3 po). Model „pamięta” jednak **reżim roku** (bessa 2018 i 2022) — to ostrzeżenie dla backtestów z LLM.

1. **Format.** Na trzy dozwolone odpowiedzi przypada średnio 99,9% prawdopodobieństwa pierwszego słowa — odczyt logitów działa, bez parsowania tekstu. Tweety i Bluesky są wyraźnie „byczne” (53% bullish), Reddit i Hacker News głównie neutralne.

2. **Zgodność z RoBERTa umiarkowana.** Korelacja wyników 0,46–0,61, kappa 0,20–0,33 (ok. 300 tys. tekstów). Modele mierzą pokrewne, ale nie to samo: RoBERTa ocenia ton wypowiedzi, LLM — nastawienie do rynku.

3. **Walidacja: LLM lepszy tylko w latach, które zna.** Na całej próbie korelacja dziennego sentymentu z 7-dniową średnią Fear & Greed jest wyższa w każdym korpusie, najbardziej na Reddicie (0,33 wobec 0,04) i w tweetach (0,38 wobec 0,21). Korelacja ze zwrotem tego samego dnia też jest wyższa (np. tweety 0,22 wobec 0,16). Ze zwrotem następnego dnia — bliska zera dla obu (≤ 0,04). Nastrój reaguje na cenę, a nie ją wyprzedza.

   **Korekta z 22.12.2026.** Po podziale na okresy przewaga LLM jest istotna wyłącznie przed 05.2024 (Reddit +0,46, tweety +0,16, newsy +0,12). Po tej dacie w żadnym z czterech korpusów nie ma istotnej różnicy (od −0,04 do +0,10). Wygląda to na przeciek, ale go nie dowodzi: po zamaskowaniu nazw, liczb i dat przewaga maleje w tweetach i newsach, a na Reddicie zostaje. Drugie wyjaśnienie to zmiana charakteru dawnych postów, z którą RoBERTa sobie nie radziła. Wcześniejszy wniosek „LLM mierzy nastrój trafniej we wszystkich korpusach” był więc zbyt mocny.

4. **H1 bez zmian.** Indeks postów z LLM w regresji przyszłych zwrotów i zmienności (kontrole jak w notebooku 10): wszystkie t poniżej 1,4 co do wartości bezwzględnej, znaki ujemne przy zwrotach (kontrariański, nieistotny) — tak samo jak RoBERTa na tej samej próbie. Brak siły prognostycznej nie wynika więc ze słabego modelu sentymentu.

5. **Test przecieku (a) — wiedza bez tekstu.** Model podaje cenę BTC dla dat do początku 2024 r. z medianą błędu ok. 20%. Od 2024 r. tkwi przy ok. 43 tys. USD, a od grudnia 2024 odmawia odpowiedzi. Data wiedzy: **04.2024**. Przed nią trafność kierunku na 7 dni wynosi 56,7%, tyle co strategia „zawsze wzrost” (55,4%). AUC 0,55 jest na granicy losowości. Średnie P(wzrost) w latach bessy było jednak niskie: 2018 — 0,01, 2022 — 0,45, wobec ok. 0,99 w latach hossy. Model nie zna tygodni, ale **zna kierunek całych lat**. Test na reżimach (H2) z użyciem LLM mógłby więc być skażony; zmiana kierunku w obrębie roku — nie.

6. **Test przecieku (b) — maskowanie.** Wynik po zamaskowaniu nazw, liczb i dat koreluje z oryginałem na 0,84 — sentyment wynika głównie z treści, nie z nazw. Indeksy oryginalny i zamaskowany mają prawie identyczny związek ze zwrotem dnia t przed i po dacie wiedzy (korelacja 0,17 i 0,22). Różnica oryginał − maska przewiduje zwrot dnia t+1 tylko przed datą wiedzy (t = 1,63, p = 0,10), a po niej — nie (t = −0,28). Kierunek jest zgodny z przeciekiem, ale efekt jest nieistotny i ekonomicznie mały. Wniosek: **w prognozie zwrotów przecieku nie widać**; w walidacji na Fear & Greed nie można go wykluczyć (punkt 3), więc zastosowania z LLM należy oceniać na okresie po dacie wiedzy.

7. **Filtr botów (notebook 06) — LLM go częściowo potwierdza.** Posty z kont oznaczonych przez filtr LLM częściej uznaje za boty/spam:
   - tweety: 88% wobec 65% wśród nieoznaczonych,
   - Bluesky: 58% wobec 36%,
   - Reddit: odwrotnie, 20% wobec 28%.

   Filtr opiera się na zachowaniu konta (częstotliwość, powtarzalność), a LLM widzi jeden post. Na Reddicie boty to głównie automoderatory i boty cenowe, których pojedynczy wpis wygląda normalnie. Wysoki odsetek „bot” wśród nieoznaczonych tweetów (65%) pokazuje, że LLM jest surowy dla postów promocyjnych. To ocena treści, nie automatyzacji konta — przybliżona precyzja, a nie dowód.

8. **Własny model (destylacja): udany technicznie, ale nie wchodzi do warstwy tłumu.** Mały model dobrze naśladuje LLM (korelacja 0,77 wobec 0,53 przed nauką) i lepiej od RoBERTa rozpoznaje nastawienie na StockTwits, których nie widział (AUC 0,77 wobec 0,70). Nie spełnia jednak pierwszego warunku: z Fear & Greed jest silniej związany tylko w 1 z 4 korpusów. Różnice są małe i nieistotne, a z wygładzaniem 7-dniowym werdykt jest ten sam. Zostaje Twitter-RoBERTa. Uczeń nie mógł tu wygrać z łatwością, bo po dacie wiedzy sam nauczyciel nie jest lepszy.

9. **Test przecieku (c) — ChronoBERT: przecieku nie wykryto.** Rocznik znający przyszłość (do 2024 r.) nie przewiduje zwrotu z następnego dnia lepiej niż rocznik, który jej nie zna (korelacja 0,01 wobec −0,01; p = 0,18). Żaden z nich go nie przewiduje, więc nagłówki nie niosą informacji o jutrzejszym kierunku. Oba przewidują zmienność następnego dnia tak samo (korelacja ok. 0,1 w latach 2020–2023 i 0,2 w 2024 r.; bez kontroli rynku). Nowszy rocznik trochę lepiej wiąże nagłówki ze zwrotem **tego samego** dnia (0,13 wobec 0,11; p = 0,04). To test pomocniczy: może to być ślad przecieku albo lepsze rozumienie nowych słów. Dwa niezależne testy, maskowanie i ChronoBERT, dają więc ten sam wniosek dla prognoz zwrotu. Rocznik 2024 nadaje bessie 2022 najmniej słów wzrostu ze wszystkich lat, a bessie 2018 już nie, więc jego pamięć o kierunku lat jest co najwyżej słaba.

10. **Test przecieku (d) — cztery modele o różnych datach wiedzy: nie rozstrzyga.** Zgodność z Fear & Greed po dacie wiedzy modelu prawie nie spada (b = −0,013; 95% przedział od −0,079 do 0,054; p = 0,36). Nie wyszła jednak kontrola metody: błąd ceny podanej bez tekstu nie rośnie istotnie po deklarowanej dacie wiedzy (p = 0,27). Powód widać na wykresie: małe modele nie znają cen z ostatnich lat przed tą datą. Phi-3.5-mini i SmolLM3 przez większość 2022 r. powtarzają jedną kwotę, a od 2023–2024 odmawiają odpowiedzi. Phi-4-mini trafia pod koniec 2025 r. tylko przypadkiem, bo odpowiada „123,456.78”, a tyle właśnie kosztował bitcoin. Deklarowana data wiedzy nie mówi więc, co model naprawdę pamięta o rynku. Przedział jest przy tym szeroki wobec samej zgodności (0,06–0,10), więc wynik **ani nie potwierdza przecieku, ani go nie wyklucza**. Zalecenie z punktu 6 zostaje: zastosowania LLM oceniać po dacie wiedzy modelu.

**Ograniczenia:**
- większość wyników z jednego modelu (4B parametrów) i jednej instrukcji; inne modele tylko w teście (d);
- próba maks. 20 tekstów dziennie z korpusu;
- data wiedzy oszacowana z cen, nie z dokumentacji;
- okres po dacie wiedzy krótki (ok. 2,7 roku, 987 dni w teście maskowania);
- maskowanie nie usuwa opisów zdarzeń („halving”, „ETF”), więc test (b) jest dolnym oszacowaniem przecieku.

**Dalej:**
- ocena obu modeli na ok. 500 ręcznie opisanych postach z naszych korpusów, bo Fear & Greed to miara rynku, a nie treści wpisów;
- kategorie postów z LLM do H3 zamiast słownika."""
