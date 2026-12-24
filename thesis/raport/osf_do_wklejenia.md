# Prerejestracja na OSF: teksty do wklejenia

**Po co:** OSF to publiczny rejestr planów badań. Wpis z datą pokazuje recenzentowi, że zasady testu na żywo ustalono przed wynikiem.

**Jak (ok. 15 minut):**
1. Załóż konto na <https://osf.io> i utwórz nowy projekt.
2. W projekcie wybierz *Registrations → New registration*, szablon **OSF Preregistration**.
3. Wklej teksty poniżej. Nazwy pól mogą się minimalnie różnić od podanych.
4. Dołącz plik `preregistracja_prognoz_na_zywo.md`. To on jest wersją obowiązującą.
5. Na końcu wybierz, czy wpis ma być od razu publiczny, czy objęty embargiem do obrony. **Zapytaj o to promotora.** Po embargu wpis staje się publiczny i zostaje na stałe.

Zrób to jak najszybciej: ocena zaczęła się 23.12.2026, a wpis nie działa wstecz. Teksty mówią o tym wprost.

---

**Title**
> Do sentiment measures of crowd, whales and institutions improve daily Bitcoin VaR and ES forecasts? A prospective out-of-sample test

**Description**
> A forward test of one hypothesis from a master's thesis. Forecasts of one-day-ahead Value-at-Risk (VaR) and Expected Shortfall (ES) for Bitcoin are produced automatically every night and written to an append-only, hash-chained log before the forecast day is over. After a fixed end date we compare one pre-specified model that uses sentiment measures of three groups of market participants with one pre-specified benchmark that uses market data only.

**Hypotheses**
> H8: the model with sentiment measures ("HAR + rynek + warstwy, ogon zależny od niezgody") has a lower expected joint VaR–ES loss than the market-only benchmark ("HAR + rynek") for one-day-ahead forecasts. The hypothesis is directional.

**Study type**
> Observational study. Data are collected from public sources; nothing is assigned or manipulated.

**Blinding**
> No blinding is involved in this study.

**Study design**
> Daily paired comparison of two forecasting models on the same days (time series, one asset). Both models are re-estimated every day on all data up to day D−1 and forecast the log return of day D.

**Existing data**
> Registration following analysis of the data (historical part) and prior to creation of most of the data (forward part).

**Explanation of existing data**
> The historical data (2018 to December 2026) were analysed in full before this registration, and the models were chosen on them. On 2024-01-11 to 2026-12-20 the joint loss of the sentiment model was 2.1% lower (one-sided p = 0.011; 0.035 after a Romano-Wolf correction). A specification curve suggests that this figure is optimistic: the median over 216 variants is about 1.2%. This registration therefore covers only the forward test. The rules were fixed on 2026-12-22 and committed to a private repository on 2026-12-23 (00:38 UTC). Forecasts from 2026-12-23 up to the date of this OSF registration already exist, and their returns are public. No forecast losses had been compared for the main test when this was written.

*(Ostatnie zdanie zostaw tylko, jeśli w dniu wysyłania nadal jest prawdziwe. Podgląd z `src.live.evaluate` też się liczy.)*

**Data collection procedures**
> Every night a scheduled job downloads public market, on-chain, derivatives and text-based data up to day D−1, estimates the models and stores VaR and ES at 1%, 2.5% and 5%. A forecast counts only if it was stored before 03:00 UTC on day D. The log is append-only and hash-chained (SHA-256), and its hash is anchored daily in the Bitcoin blockchain with OpenTimestamps from the run after 2026-12-24 onwards. Missing days are not filled in later.

**Sample size**
> All valid daily forecasts from 2026-12-23 to 2027-05-31, about 160 days.

**Sample size rationale**
> The end date is set by the thesis deadline. A block bootstrap on 2024–2026 losses gives a power of 28% for the historical effect (−2.1%) and 8% for half of it. A non-significant result will therefore not be read as evidence against H8; we will report the effect size with a confidence interval.

**Stopping rule**
> One analysis after 2027-05-31. Earlier looks serve technical checks only and cannot change, shorten or extend the test.

**Measured variables**
> Outcome: daily log return of Bitcoin in percent. Predictors: realised volatility from 5-minute prices, option-implied volatility and other market variables (both models); sentiment indices of the crowd, whales and institutions and the dispersion between them (sentiment model only).

**Indices**
> Each group index is the mean of its standardised measures available on a given day and is computed only when at least two measures are available.

**Statistical models**
> Joint FZ0 loss (Fissler and Ziegel, 2016; Patton, Ziegel and Chen, 2019), averaged over the three levels, each divided by the benchmark's mean loss in the evaluation period. One-sided Diebold-Mariano test with HAC standard errors.

**Inference criteria**
> One primary test, alpha = 0.05, one-sided. All other comparisons are descriptive and will be labelled as such.

**Data exclusion**
> Forecasts stored after 03:00 UTC on the forecast day are excluded from the main test. No other exclusions; no outlier removal.

**Missing data**
> Measures that are delayed at the source drop out of the group index according to a fixed rule described in the attached document. Forecasts are never revised afterwards.

**Exploratory analysis**
> Single VaR/ES levels, a variant with the Baa credit spread, machine-learning models, 7- and 30-day horizons, VaR coverage tests, volatility loss (QLIKE) and a volatility-targeting strategy.

**Other**
> The binding version of the plan, with a dated list of changes, is the attached document (in Polish).
