"""Tekst wniosków notebooka 15 - aktualizować po przeliczeniu."""

TEXT = """**W skrócie:** żaden z trzech pomysłów nie przeszedł swojego testu głównego. To zawęża H8: nastroje pomagają w modelu typu HAR, ale nie w modelach foundation, a sama nietypowość ich układu nie wystarcza.

1. **Modele foundation nie korzystają z nastrojów.** Po ETF-ach średnia Chronos-2 i TimesFM 3.0 z nastrojami jest praktycznie taka sama jak bez nich (+0,03%, p = 0,53). Osobno: Chronos-2 −0,55% (p = 0,12), TimesFM 3.0 +0,65% (p = 0,83).
2. **Oba modele są przy tym słabsze od prostego HAR + rynek** (strata wyższa o ok. 5%), choć liczba przekroczeń VaR jest bliska obiecanej. Duży model bez uczenia na naszych danych nie zastępuje tu małego modelu z dobrze dobranymi zmiennymi.
3. **Nietypowy układ grup nie poprawia prognozy ogona** (+0,05%, p = 0,60). Sieć, która nie widziała ceny, wskazała wprawdzie maj i listopad 2022 (LUNA i FTX), ale najbardziej nietypowe były pierwsze miesiące i koniec 2021 r. To opis rynku, a nie ostrzeżenie.
4. **Nastroje nie mówią, kiedy zaufać sygnałowi trendu.** Drugi model zgaduje (AUC 0,48), a strategia z jego oceną zarabia o 2,4 punktu procentowego rocznie mniej niż ta sama strategia ze stałą pozycją (p = 0,65).

**Co z tego wynika.** Wyniki 1 i 2 powtarzają to, co widać w GAS, ES-CAViaR, lasach kwantylowych i GARCH-MIDAS (notebooki 12 i 13): zysk H8 jest związany z konkretną konstrukcją modelu. W pracy trzeba to napisać wprost. Wyniki 3 i 4 zamykają dwa kierunki, do których nie warto wracać."""
