"""Tekst wniosków notebooka 10 (H1, H2) - aktualizować po przeliczeniu (zwłaszcza po uzupełnieniu Reddita
i po zastąpieniu gotowego modelu sentymentu własnym)."""

TEXT = """**Wynik wstępny dla H1: w większości niepotwierdzona.** Sentyment postów nie przewiduje ani zwrotów, ani zmienności ponad miarami rynkowymi i Fear & Greed; newsy krypto są w dużej mierze echem rynku. Jedynym tekstem z informacją ponad rynkiem jest ton mediów na świecie (GDELT) — i działa przekornie. **H2: potwierdzona dla uwagi, niepotwierdzona dla tonu.**

1. **Newsy powtarzają rynek, posty mniej.** Fear & Greed, przeszłe zwroty i zmienność wyjaśniają 46% zmienności tonu newsów krypto (zwrot z ostatniego tygodnia: t ≈ 7,7) i tylko 16% tonu postów, 13% tonu Hacker News i 11% tonu GDELT. Ton postów też idzie za zwrotem z ostatniego tygodnia (t ≈ 3,6 na pełnym archiwum Reddita), ale w większości nie jest kopią rynku — to, co w nim zostaje, nie przekłada się jednak na przyszłe ceny.

2. **Posty: brak informacji ponad rynkiem.** Ton postów (po odfiltrowaniu botów) nie przewiduje zwrotów ani zmienności w horyzoncie 1–30 dni (|t| < 1,7, także bez Fear & Greed w kontrolach) i nie wyprzedza zmian Fear & Greed (t ≈ 0; na niepełnych danych t ≈ 1,8 — ten słaby ślad zniknął po uzupełnieniu Reddita). To zgodne z H4: nastrój samego tłumu niesie informację tylko w połączeniu z innymi grupami (rozrzut), nie osobno.

3. **Ton mediów na świecie działa przekornie.** Bardziej pozytywny ton artykułów w GDELT zapowiada niższe zwroty BTC — w kolejnym dniu (t ≈ −3,2), tygodniu (t ≈ −2,6) i miesiącu (t ≈ −2,1), ponad Fear & Greed i zmiennością implikowaną. Wzór pasuje do literatury o nadmiernym optymizmie mediów na szczytach (Tetlock, 2007, dla akcji). Ton newsów krypto daje ten sam znak przy 30 dniach (t ≈ −2,0) i słabo zapowiada zmienność (t ≈ 2,0).

4. **Uwaga zapowiada zmienność (H2).** Wzrost udziału artykułów o BTC w The Guardian zapowiada wyższą zmienność w kolejnych 7 i 30 dniach (t ≈ 3,5–3,6), podobnie odsłony Wikipedii (t ≈ 2,9 przy 7 dniach) i Google Trends (t ≈ 2,3) — ponad zmiennością zrealizowaną i implikowaną. Liczba artykułów w GDELT i udział BTC w newsach krypto nie działają. Wikipedia i Google zapowiadają też wyższe zwroty (t ≈ 2,2–2,7): napływ uwagi to napływ nowych kupujących.

5. **Ton nie zapowiada zmian reżimu (H2).** Ani ton, ani uwaga nie zmieniają istotnie szansy wejścia w burzę ani wyjścia z niej w kolejnym tygodniu (|t| < 1,9). Moc testu jest mała — w próbie jest tylko 6–9 przejść — ale wynik jest zgodny z notebookiem 03: reżimy BTC różnią się ryzykiem, a nie kierunkiem, więc „ton → kierunek reżimu” trudno sprawdzić. Proponujemy przeformułować tę część H2 na „ton → kierunek ceny”, gdzie odpowiedzią jest punkt 3.

6. **Narracje idą za zmiennością, nie przed nią (H2).** Udziały 40 tematów z nagłówków nie poprawiają prognozy zmienności na 7 dni (błąd +0,2%, p = 0,78), ani na 1 dzień (0,0%) i 30 dni (+3,2%). Gdy zmienność rośnie, w tym samym tygodniu przybywa tekstów o poziomach ceny (t ≈ 6,5), rekordach (t ≈ 5,4) oraz inflacji i Fed (t ≈ 3,9). Żaden temat nie jest silnym zwiastunem: po korekcie na 40 porównań zostaje tylko XRP i spór z SEC (p = 0,047, niższa zmienność), i to na granicy. Znaczenie ma więc to, ile się mówi (uwaga), a nie o czym.

**Ograniczenia.** Sentyment postów jest od 22.12 kompletny (pełne archiwum Reddita 2014–2026), ale pochodzi z gotowego modelu (Twitter-RoBERTa) — wynik H1 może się zmienić po zastąpieniu go własnym modelem dostrojonym do krypto (rozszerzenie uzgodnione z promotorem). Regresje są w próbie; wiele porównań — pojedyncze t ≈ 2 czytać ostrożnie.

**Dalej:** przeliczyć z własnym modelem sentymentu (Reddit uzupełniony i przeliczony 22.12); ton GDELT jako zmienna w prognozach poza próbą (dziś w grupie „uwaga” turnieju z notebooka 04, która przy dłuższych horyzontach szkodzi)."""
