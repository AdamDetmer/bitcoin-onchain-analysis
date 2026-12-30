# H8: wrażliwość na bloki i kwartały

To diagnostyka eksploracyjna na zapisanych prognozach po ETF-ach. Modele nie są tu ponownie uczone.
Okres: 2024-01-11 – 2026-12-21; dni: 1076; zmiana łącznej straty H8: **−2,02%**.
Wartości ujemne oznaczają niższą stratę H8.

## Blokowy bootstrap kołowy

| Długość bloku | Efekt | 95% przedział | Jednostronne p z wycentrowanego bootstrapu | Próbki z poprawą |
|---:|---:|---:|---:|---:|
| 1 dzień | −2,02% | [−3,67%; −0,57%] | 0,009 | 99,8% |
| 5 dni | −2,02% | [−3,73%; −0,52%] | 0,013 | 99,6% |
| 10 dni | −2,02% | [−3,67%; −0,62%] | 0,008 | 99,9% |
| 20 dni | −2,02% | [−3,67%; −0,59%] | 0,011 | 99,9% |
| 30 dni | −2,02% | [−3,79%; −0,53%] | 0,012 | 99,7% |
| 60 dni | −2,02% | [−3,76%; −0,53%] | 0,013 | 99,7% |

Odsetek próbek z poprawą to odsetek bootstrapowych średnich poniżej zera, a nie prawdopodobieństwo, że H8 jest lepszy.
Wartości p pokazują wrażliwość na zależność czasową dla kilku bloków; nie są poprawione za wybór długości bloku.
To nie jest niezależna replikacja: używa tych samych prognoz i okresu co test główny.
Nie zastępują globalnej poprawki BH/BY ani testu głównego z prerejestracji.

## Usunięcie jednego kwartału

| Usunięty kwartał | Dni pozostałe | Efekt H8 |
|---|---:|---:|
| 2024Q1 | 995 | −2,03% |
| 2024Q2 | 985 | −2,16% |
| 2024Q3 | 984 | −2,12% |
| 2024Q4 | 984 | −2,01% |
| 2025Q1 | 986 | −2,35% |
| 2025Q2 | 985 | −1,84% |
| 2025Q3 | 984 | −2,03% |
| 2025Q4 | 984 | −2,28% |
| 2026Q1 | 986 | −1,77% |
| 2026Q2 | 985 | −2,05% |
| 2026Q3 | 984 | −2,22% |
| 2026Q4 | 994 | −1,39% |

Po usunięciu dowolnego pojedynczego kwartału znak poprawy pozostaje (0 z 12 usunięć daje efekt ≥ 0).
Ostatni kwartał w tabeli jest niepełny i kończy się 21.12.2026.

Ograniczenie: To eksploracyjna analiza stałych prognoz. Wartości p z bootstrapu blokowego nie są poprawione za wielokrotne porównania i nie zastępują testu z prerejestracji ani globalnego rejestru.
