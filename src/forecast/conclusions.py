"""Tekst wniosków notebooka 04 (oddzielnie, bo zależy od wyników - aktualizować po przeliczeniu)."""

TEXT = """**Wynik:** na nieznanych danych z lat 2025–2026 najwięcej do prognozy zmienności wnosi **rynek opcji** (zmienność implikowana). **Nasze warstwy dokładają najwięcej przy horyzoncie 30 dni** — model liniowy z rynkiem i warstwami jest tam najlepszy ze wszystkich 16 modeli, a poprawa względem samego rynku jest istotna w teście Clarka-Westa. Przy 1 dniu wygrywa XGBoost. Kierunku ceny nie przewiduje żaden model. (Sentyment postów w warstwie tłumu jest liczony po odfiltrowaniu botów — notebook 06.)

1. **Efekt weekendowy.** Zmienność BTC w soboty jest ok. 3 razy niższa niż w dni robocze. Chronos-2 początkowo wyprzedzał HAR o ok. 20% przy 1 dniu — sprawdziliśmy, że to nie przeciek informacji, tylko ta sezonowość, którą Chronos widzi w historii szeregu. Wszystkie modele dostały więc dzień tygodnia prognozowanego dnia (znany z góry); HAR w tabelach to HAR z dniem tygodnia, a przewaga Chronos-2 na samej zmienności zniknęła.

2. **Rynek ponad HAR.** Dodanie zmiennych rynkowych (głównie DVOL) obniża błąd QLIKE względem HAR o ok. 14% (1 i 7 dni) i 22–28% (30 dni).

3. **Warstwy ponad rynkiem pomagają przy 30 dniach.** Model HAR + rynek + warstwy jest najlepszy przy 30 dniach w obu scenariuszach (błąd o 29–34% niższy niż HAR, R² poza próbą 0,26–0,31). Względem modelu bez warstw błąd spada o 8–10%; test Clarka-Westa — właściwy dla modeli zagnieżdżonych — uznaje tę poprawę za istotną (p ≈ 0,04 w obu scenariuszach), choć zbyt ostrożny tu Diebold-Mariano nie (p ≈ 0,16–0,22). Przy 1 i 7 dniach warstwy ponad rynkiem nic nie dodają. Ponad samym HAR warstwy poprawiają prognozę istotnie przy każdym horyzoncie (o 2–9%).

4. **XGBoost wygrywa przy 1 dniu, modele liniowe przy dłuższych horyzontach.** Przy 1 dniu XGBoost ma błąd o 18–20% niższy niż HAR (R² poza próbą ok. 0,2) — nieliniowo łączy dzień tygodnia z poziomem zmienności. Przy 7 dniach XGBoost na wszystkich zmiennych jest przeuczony (błąd o 12–31% wyższy niż HAR), a modele liniowe (OLS, Elastic Net) są stabilniejsze.

5. **Sieci i modele typu foundation nie pokonują prostych modeli.** LSTM na zmiennych HAR + rynek jest zbliżony do HAR przy 1 i 7 dniach i lepszy od niego przy 30 dniach (−13% do −19%), ale słabszy od modelu liniowego; LSTM na wszystkich zmiennych jest przeuczony przy krótkich horyzontach. Chronos-2 bez uczenia na naszych danych z kowariantami rynku i warstw poprawia się względem wersji bez kowariantów przy 7 dniach (ok. −4%, p ≈ 0,05), ale przy 30 dniach model liniowy jest od niego istotnie lepszy (ok. −25%, p ≈ 0,04–0,05). Przy ok. 2,5 tys. dni nauki prostsze modele są trudne do pobicia.

6. **Niezgoda w modelu reżimów.** MS-GARCH z rozrzutem w prawdopodobieństwach przejść ma o ok. 2,5% niższy błąd niż ten sam model ze stałymi przejściami — istotnie w scenariuszu z uczeniem raz (p ≈ 0,03), na granicy w scenariuszu kroczącym (p ≈ 0,12). Modele GARCH z dziennych zwrotów przegrywają jednak przy 1 dniu z modelami opartymi na zmienności zrealizowanej — to znany wynik literatury.

7. **Uwaga i ton mediów szkodzą przy dłuższych horyzontach.** Model z uwagą jest przy 30 dniach gorszy od modelu z samym rynkiem; główną przyczyną jest ton GDELT, którego poziom przesunął się w okresie testowym, oraz zmiana źródła postów między nauką (tweety) a testem (Bluesky).

8. **Kierunek ceny: brak przewidywalności.** AUC 0,45–0,49 dla modeli na wszystkich zmiennych (0,5 = zgadywanie). Wynik spójny z H4 i H5: badane zmienne mówią o ryzyku, nie o kierunku.

**Ograniczenia:** jeden okres testowy (2025–2026, cały po wejściu ETF-ów); przy 7 i 30 dniach prawie wszystkie modele są w zbiorze najlepszych (MCS), bo dwa lata testu to za mało, by je statystycznie rozdzielić; nakładające się prognozy zmniejszają efektywną liczbę obserwacji.

**Dalej:** prognozy VaR/ES (H8, notebook 05), ponowny test warstw i tekstów po uzupełnieniu archiwum Reddita i po zastąpieniu gotowego modelu sentymentu własnym."""
