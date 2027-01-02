# Wynik testu na wielu monetach (2.01.2027)

Plan i kod zamrożono 2.01.2027 o 2:22 (`plan_testu_wielu_monet_zgoda.json`), test uruchomiono po zamrożeniu, jeden raz. Plan i kod są w commicie 39c6c35 z 2:26:08, a plik z wynikiem zapisał się o 2:26:15; test trwał wtedy już kilka minut, więc commit potwierdza treść zasad sprzed wyniku, a nie sprzed uruchomienia. Wynik jest opisany w osobnym pliku, bo plan po zamrożeniu się nie zmienia.

**Werdykt wyliczony przez kod: hipoteza odrzucona, dane wykluczają efekt, który miałby znaczenie.**

| | Wynik |
|---|---|
| Zmiana łącznej straty VaR i ES (minus = lepiej) | +0,013% (błąd standardowy 0,005%) |
| Test jednostronny | p = 0,99 |
| Lepszy od placebo | w 1% z 200 losowań |
| Różnica VaR 5% między największą a najmniejszą niezgodą | −0,2% (hipoteza zakładała wyraźnie dodatnią) |
| Dni, monety | 1096 dni, średnio 101 monet dziennie |

Opisowo, bez wpływu na werdykt:

| | Zmiana straty |
|---|---|
| 2024 / 2025 / 2026 | +0,031% / +0,003% / +0,007% |
| 40 monet o największym obrocie | +0,006% |
| pozostałe monety | +0,018% |
| sygnał ze znakiem (duzi minus tłum) | −0,001% |

## Co z tego wynika

- Niezgoda największych traderów i wszystkich kont nie zapowiada głębszych spadków na innych monetach.
- To nie wynika z małej liczby danych: efekt ok. 8% test wykryłby z prawdopodobieństwem 84%, a średnia zmiana straty wynosiłaby wtedy −0,047%.
- H8 należy opisywać jako wynik dla Bitcoina po wejściu ETF-ów, a nie jako ogólną prawidłowość.

## Czego z tego nie wolno wywnioskować

- Że H8 na Bitcoinie jest fałszywa. Test sprawdzał jeden składnik (pozycje największych traderów), a nie nastroje trzech grup.
- Że sygnał nie działa w czasie na pojedynczej monecie. Test porównywał monety między sobą w tym samym dniu.
- Że większa niezgoda szkodzi. Pogorszenie jest znikome i tego kierunku nie testowano.
