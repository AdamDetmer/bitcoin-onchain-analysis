# Zdania zapisane przed wynikiem: kontrola placebo Chronos-2

Zapisano 2.01.2027 o 2:30, przed uruchomieniem kontroli. Zasady obliczeń i odczytu są w `src/forecast/chronos_placebo.py`; ten plik dodaje tylko zdania, które wpiszemy do notebooka 04.

To kontrola istniejącego wyniku bez wartości p, poza rejestrem 97 testów. Dziś piszemy, że po dodaniu zmiennych rynku i warstw błąd Chronos-2 bez uczenia spada o ok. 10% przy 1 dniu i o ok. 3% przy 7 dniach, a przy 30 dniach rośnie.

Każdy horyzont (1, 7 i 30 dni) odczytujemy osobno:

| Odczyt | Zdanie do notebooka 04 |
|---|---|
| **treść** | „Poprawa przy h dniach wynika z treści zmiennych: ani losowe szeregi, ani te same zmienne przesunięte w czasie nie dały takiej poprawy.” |
| **artefakt** | „Poprawy przy h dniach nie można przypisać treści zmiennych, bo szeregi bez właściwej informacji dały co najmniej połowę tej poprawy.” |
| **niejasne** | „Kontrola nie rozstrzyga, czy poprawa przy h dniach wynika z treści zmiennych.” |
| **brak poprawy** | „Przy h dniach dodatkowe zmienne nie zmniejszają błędu Chronos-2.” |

Dodatkowe ustalenia:

- **Kontrola odtworzenia:** jeśli wersje bez placebo nie odtworzą zapisanych prognoz (różnica zmiany błędu powyżej 0,5 pkt proc.), wyniku nie odczytujemy. Najpierw szukamy przyczyny i opisujemy ją w dzienniku.
- **Przerwany przebieg** wznawia się z tymi samymi losowaniami, więc przerwa nie unieważnia kontroli.
- **Niezależnie od wyniku** nie zmienia się wniosek, że model liniowy jest trudny do pobicia, ani decyzja, by nie używać Chronos-2 w prognozach VaR i ES.
- Podajemy wszystkie trzy horyzonty, także niekorzystne.
