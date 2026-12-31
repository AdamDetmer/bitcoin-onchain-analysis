# Analiza Pareto: koszt obliczeń vs zysk dokładności poza próbą

Wykres: [pareto_frontier.png](figures/pareto_frontier.png).
Wszystkie straty pochodzą bezpośrednio z plików wynikowych projektu; czasy dla modeli OLS/ENet/XGB
zmierzono lokalnie na CPU, dla `Chronos-2 dostrojony` odczytano z `finetune_final.log`,
a dla modeli bez zapisanego logu podano wyraźnie oznaczony rząd wielkości.

## A. Zmienność 1-dniowa (`QLIKE`, test `2025–2026`, schemat B, vs `HAR`)

| Model | Rodzina | `QLIKE` vs `HAR` (%) | Czas (s) | Pareto | Źródło czasu |
|---|---|---:|---:|:---:|---|
| XGBoost: HAR + rynek | ML | -23.54% | 6.2 | tak | CPU, zmierzone lokalnie (× 24 mies.) |
| XGBoost: wszystko | ML | -17.46% | 14.0 |  | CPU, zmierzone lokalnie (× 24 mies.) |
| HAR + rynek + warstwy + Baa | ekonometria | -14.62% | 0.3 | tak | CPU, zmierzone lokalnie (× 24 mies.) |
| HAR + rynek + warstwy | ekonometria | -14.42% | 0.2 | tak | CPU, zmierzone lokalnie (× 24 mies.) |
| HAR + rynek | ekonometria | -14.05% | 0.2 | tak | CPU, zmierzone lokalnie (× 24 mies.) |
| HAR + rynek + uwaga | ekonometria | -13.17% | 0.3 |  | CPU, zmierzone lokalnie (× 24 mies.) |
| Elastic Net: wszystko | ML | -11.91% | 6.7 |  | CPU, zmierzone lokalnie (× 24 mies.) |
| TimesFM 3.0: + rynek i warstwy | foundation | -7.84% | 90.0 |  | GPU, rząd wielkości (zero-shot) |
| Chronos-2: + rynek i warstwy | foundation | -7.53% | 90.0 |  | GPU, rząd wielkości (zero-shot) |
| Chronos-2 dostrojony: + rynek i warstwy | foundation FT | -5.11% | 1648.0 |  | GPU, dokładny log finetune_final.log |
| LSTM: HAR + rynek | deep learning | -2.72% | 150.0 |  | GPU, rząd wielkości (brak logu czasu) |
| HAR + warstwy | ekonometria | -2.00% | 0.3 |  | CPU, zmierzone lokalnie (× 24 mies.) |
| HAR | ekonometria | +0.00% | 0.2 | tak | CPU, zmierzone lokalnie (× 24 mies.) |
| TimesFM 3.0: sama zmienność | foundation | +1.73% | 60.0 |  | GPU, rząd wielkości (zero-shot) |
| Chronos-2: sama zmienność | foundation | +2.42% | 60.0 |  | GPU, rząd wielkości (zero-shot) |
| Chronos-2 dostrojony: sama zmienność | foundation FT | +10.70% | 3365.0 |  | GPU, dokładny log finetune_final.log |
| LSTM: wszystko | deep learning | +25.66% | 180.0 |  | GPU, rząd wielkości (brak logu czasu) |
| GARCH-t | ekonometria | +61.92% | 18.0 |  | CPU, szacunek (scipy MLE × 24 mies.) |
| MS(2)-GARCH-t + rozrzut (TVTP) | ekonometria | +62.42% | 180.0 |  | CPU, szacunek (TVTP MLE × 24 mies.) |
| MS(2)-GARCH-t | ekonometria | +68.03% | 120.0 |  | CPU, szacunek (multi-start MLE × 24 mies.) |
| Naiwny | ekonometria | +68.88% | 0.1 | tak | CPU, zmierzone lokalnie (× 24 mies.) |

## B. Ryzyko ogona VaR/ES (łączna strata `FZ0`: `1%, 2,5%, 5%`, vs `HAR + rynek`)

| Model | Rodzina | `FZ0` `2021–2026` (%) | `FZ0` `po ETF` (%) | Czas (s) | Pareto po ETF | Pareto 2021–2026 |
|---|---|---:|---:|---:|:---:|:---:|
| H8 (ogon: niezgoda) | H8 | -0.23% | -2.02% | 12.0 | tak |  |
| HAR+_H8_L1_FZ0 (FZ0 CV) | H8+ | -1.09% | -1.95% | 24.0 |  | tak |
| H8 + Baa | H8 | -0.18% | -1.89% | 12.5 |  |  |
| HAR+_H8_L1 (pinball CV) | H8+ | -0.79% | -1.63% | 23.0 |  | tak |
| H8_L1 (pinball CV) | H8+ | -0.57% | -1.62% | 22.0 |  | tak |
| XGBoost: wszystko | ML | +0.01% | -1.14% | 42.1 |  |  |
| EVT-HAR + rynek | EVT | — | -0.59% | 40.0 |  |  |
| HAR+ (stronger_base) | ekonometria | -0.50% | -0.43% | 1.0 | tak | tak |
| Elastic Net: wszystko | ML | +0.46% | -0.34% | 20.1 |  |  |
| HAR + rynek + warstwy | ekonometria | -0.05% | -0.14% | 0.7 | tak | tak |
| HAR + rynek + warstwy + Baa | ekonometria | +0.01% | -0.08% | 0.9 |  |  |
| HAR + rynek | ekonometria | +0.00% | +0.00% | 0.6 | tak | tak |
| HAR | ekonometria | +1.47% | +1.16% | 0.5 | tak | tak |
| MS(2)-GARCH-t + rozrzut (TVTP) | ekonometria | +4.71% | +5.50% | 540.0 |  |  |
| GARCH-t | ekonometria | +4.94% | +6.27% | 60.0 |  |  |
| MS(2)-GARCH-t | ekonometria | +4.74% | +6.64% | 360.0 |  |  |
| Symulacja historyczna (500 dni) | bazowy | +6.81% | +9.59% | 0.2 | tak | tak |
