# Syntetyczny stan dowodów

Źródło: `rejestr_testow.csv` (testy główne). Wygenerowano poleceniem `python -m src.summary.evidence_summary`.

## Cały rejestr

- Testów: **97**.
- Surowe `p < 0,05`: **21**.
- Po korekcie Benjamini–Hochberga (`q_BH < 0,05`): **4**.
- Po korekcie Benjamini–Yekutieli (`q_BY < 0,05`): **3**.

Korekty BH i BY obejmują cały rejestr testów głównych. Testy są zależne; BY kontroluje FDR przy dowolnej zależności.
Wartości Romano–Wolfa z analiz szczegółowych dotyczą osobnych rodzin porównań i nie są tym samym co `q_BH` ani `q_BY`.

## Wyniki według hipotezy

| Hipoteza | Testy | Surowe `p < 0,05` | BH `q < 0,05` | BY `q < 0,05` |
|---|---:|---:|---:|---:|
| H1 | 2 | 0 | 0 | 0 |
| H2 | 6 | 0 | 0 | 0 |
| H3 | 5 | 3 | 2 | 2 |
| H4 | 2 | 1 | 0 | 0 |
| H5 | 3 | 1 | 0 | 0 |
| H6 | 4 | 1 | 0 | 0 |
| H7 | 2 | 0 | 0 | 0 |
| H8 | 61 | 15 | 2 | 1 |
| Kierunek | 3 | 0 | 0 | 0 |
| Tekst | 7 | 0 | 0 | 0 |
| Zmienność | 2 | 0 | 0 | 0 |

Globalne BH przechodzą w grupie H8 testy: `Placebo: przesunięte nastroje dają tyle samo`, `H8 vs EVT-GARCH`. Nie ma wśród nich testu głównego H8 pokazanego niżej.

## Główny test H8

| Porównanie | Efekt z rejestru | Surowe p | Globalne q BH | Globalne q BY |
|---|---:|---:|---:|---:|
| Nastroje i niezgoda poprawiają VaR/ES po ETF-ach (test główny) | −2,021 | 0,006 | 0,065 | 0,337 |

Wniosek dla H8: wynik jest istotny bez korekty, ale nie przechodzi korekty obejmującej wszystkie testy główne w rejestrze.
Wartość efektu jest podana dokładnie w jednostce zapisanej w rejestrze; dla głównego H8 oznacza zmianę łącznej straty FZ0 w procentach.
