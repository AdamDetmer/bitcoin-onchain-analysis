# Raport Event-Shock & Decay (świece 5-min Binance, 2018–2026)

Przeanalizowano **427** zdarzeń makro i FOMC z dokładnym czasem publikacji (`08:30 ET` / `14:00 ET`) w porównaniu z dopasowanymi oknami kontrolnymi dokładnie 7 dni wcześniej.

## 1. Mediana reakcji w mikrostrukturze 5-minutowej

| Zdarzenie | N | Pre-drift 15m (%) | Impuls 15m (%) | Kontrola 15m (%) | Skok RV 15m (vs tło) | Kontrola RV 15m | Skok wolumenu 15m | Czas zaniku (min) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **FOMC** | 73 | 0.195% | **0.283%** | 0.140% | **1.83x** | 0.86x | **2.72x** | 15 min |
| **CPI** | 107 | 0.143% | **0.433%** | 0.149% | **2.37x** | 0.97x | **3.74x** | 20 min |
| **NFP** | 107 | 0.135% | **0.316%** | 0.162% | **1.77x** | 1.08x | **2.51x** | 10 min |
| **GDP** | 36 | 0.093% | **0.128%** | 0.239% | **1.21x** | 1.40x | **1.20x** | 5 min |

## 2. Model `EventShockPredictor` (Out-of-Sample)
- Zbiór treningowy: `232` zdarzeń, zbiór testowy OOS: `100` zdarzeń (`2024-11-07` → `2026-12-10`)
- **`log(post_rv_1h)` R² (OOS)**: **0.4226**
- **`big_shock_1h` ROC-AUC (OOS)**: **0.6511**

![Krzywa zaniku 5m](figures/event_shock_decay.png)
