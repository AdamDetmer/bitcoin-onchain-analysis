# Raport nowych modeli `src/meta_risk` (Walk-Forward, zero-leakage)

Zestawienie wyników **poza próbą (Out-of-Sample)** przy ścisłym zachowaniu porządku czasowego:
- Wszystkie kolumny dzienne w pliku godzinowym przesunięte o `+24h`, a wskaźniki z `sentiment_panel.parquet` (`tlum`, `wieloryby`, `instytucje`, `div_rozrzut`, `skew_25d`, `etf_flow_total_musd`) dołączone jako **zamknięty dzień `D-1`**.
- Walk-forward refit co `720h` (~30 dni) z `24h` embargo przed każdym oknem testowym.
- Parametry alokatora dobrane wyłącznie na `Val`: `target_rv_quantile=0.4`, `bear_cap=0.15`, `pullback_cap=0.45`, `stress_cutoff=0.65`.
- Symulacja portfela wykonywana wyłącznie na **nienakładających się 24h przedziałach** z prowizją `0.05%` za stronę.

## 1. Wyniki na zbiorach `Val` i `Test OOS`

| Metryka | Val (`75%–90%`) | Test OOS (`90%–100%`) |
| :--- | :---: | :---: |
| Zakres czasu | `2025-05-17` → `2026-02-24` | `2026-02-26` → `2026-09-18` |
| **`ConformalRiskPredictor` — `log(RV_24h)` R²** | **0.4549** | **0.4848** |
| **`ConformalRiskPredictor` — Pokrycie pasma CQR 90%** | **89.01%** | **88.93%** |
| Średnia szerokość pasma CQR 90% | 8.76% | 8.44% |
| **`VolatilityBreakoutClassifier` — ROC-AUC** | **0.7501** | **0.7550** |
| Volatility Breakout — Top 20% vs Bottom 20% (Lift) | 35.4% vs 3.4% (**10.48x**) | 30.4% vs 1.4% (**21.03x**) |
| **Portfel: `RegimeTailAllocator` Zwrot Netto** | **-11.69%** | **+13.64%** |
| Portfel: Buy & Hold BTC (ten sam okres) | -33.74% | +19.53% |
| **Przewaga nad Buy & Hold** | **+22.04 pp** | **-5.89 pp** |
| **Max Drawdown: Allocator vs Buy & Hold** | **-19.97%** vs -48.82% | **-10.16%** vs -28.32% |
| **Sharpe / Sortino / Calmar (Allocator)** | -0.78 / -1.03 / -0.59 | **1.11** / **1.90** / **1.34** |
| Sharpe Buy & Hold | -1.24 | 1.06 |
| Średnia ekspozycja na BTC | 44.9% | 48.4% |

## 2. Najważniejsze cechy (ważność w ostatnim modelu walk-forward)

### Prognoza zmienności `log(RV_24h)`
- `atr_24h_rel`: `0.1426`
- `high_low_ratio_1h`: `0.1343`
- `atr_14h_rel`: `0.0910`
- `day_sin`: `0.0484`
- `rv_past_6h`: `0.0391`
- `rv_past_168h`: `0.0388`
- `dist_to_high_168h`: `0.0264`
- `delta_call_atm_30d`: `0.0263`
- `day_cos`: `0.0242`
- `dvol_close`: `0.0201`

### Prognoza ekspansji zmienności (`VolatilityBreakoutClassifier`)
- `atr_24h_rel`: `0.1153`
- `atr_14h_rel`: `0.0965`
- `delta_call_atm_30d`: `0.0334`
- `dvol_close`: `0.0318`
- `dist_to_high_168h`: `0.0299`
- `day_sin`: `0.0246`
- `n_wieloryby`: `0.0225`
- `rv_past_168h`: `0.0192`
- `rv_past_24h`: `0.0186`
- `delta_call_momentum_24h`: `0.0156`

## 3. Wykres ewaluacyjny
![Ewaluacja meta_risk](figures/meta_risk_evaluation.png)
