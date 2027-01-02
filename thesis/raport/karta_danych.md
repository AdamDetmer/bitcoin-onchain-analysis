# Datasheet: Bitcoin participant sentiment panel, 2014–2026

Structure follows Gebru et al., *Datasheets for Datasets*.

## Motivation

The panel was built for a master's thesis that asks whether the sentiment of three groups of Bitcoin market participants (the crowd, large holders and institutions) helps to forecast market regimes and one-day tail risk. The three layers existed separately in public sources; this dataset aligns them on a common daily calendar and documents when each value was actually known.

## What is released

Daily aggregates only: one row per UTC day, 17 September 2014 to 21 December 2026 (4,478 rows, 212 columns). **No posts, usernames or links to posts are included.** Code to rebuild the text corpora from the original sources is in the repository.

| Layer | Example columns | Original source |
|---|---|---|
| Crowd | mean tone of posts, Fear & Greed, funding rates, long/short ratios, Kimchi premium | corpora below; alternative.me; Binance, Deribit, Bitfinex |
| Large holders | exchange net flows, Coin Days Destroyed, share of old coins spent | Coin Metrics, Google BigQuery public Bitcoin data |
| Institutions | Coinbase premium, CME positions, GBTC premium, spot ETF flows, option skew, put/call ratio | Coinbase, CFTC, issuers and DefiLlama, Deribit |
| Context | realized volatility, macro series, uncertainty indices, news counts | Binance, FRED, published indices, GDELT, Wikipedia |

### Text corpora behind the tone columns

| Corpus | Texts | Period | Source and terms |
|---|---|---|---|
| Tweets about Bitcoin | 21.7 million | 2010–Mar 2023, with gaps (none in 2020) | two Kaggle collections, CC0 |
| Reddit submissions | 3.55 million | 2012–2026 | Arctic Shift archive |
| Bluesky posts | 1.40 million | Feb 2023–2026 | official AT Protocol API |
| Hacker News | 203 thousand | 2010–2026 | official Algolia API |
| Crypto news headlines (CryptoVision) | 119 thousand | Aug 2017–Aug 2025 | Mendeley Data, CC BY 4.0 |
| The Guardian | 4.8 thousand | Jun 2011–2026 | official API |

## Processing

- **Tone** is the probability of positive minus negative from Twitter-RoBERTa (`cardiffnlp/twitter-roberta-base-sentiment-latest`), averaged per day.
- **Automated accounts** are removed with published rules (name, posting volume, repeated templates, round-the-clock activity, price tickers, link feeds) plus a campaign rule for copy-pasted text. Accounts flagged as automated wrote 50% of tweets, 61% of Bluesky posts and 6% of Reddit submissions. The rules were not validated against a labelled bot set.
- **Timing.** A test on 16 random past days rebuilt the panel from data available on that day only; no variable depended on later data. Standardisation uses the previous 365 days, never the current one.

- **Check against other sources.** On 30 December 2026 all 17 sentiment measures and the market controls were downloaded again, rebuilt from raw files or compared with a different provider (29 comparisons, `src/summary/input_check.py`). Daily changes match best on the same day, with no sign of values from the following day. The one exception is large-trader positioning: it matches the raw exchange files exactly, but the only alternative series covers 173 days and a different contract.
- **Check against published data.** On 1 January 2027 the panel was compared with the replication files of Oliveira, Felix and Rodrigues (2026) and of a 2026 Greenwich dissertation (`src/summary/published_check.py`). Price, Fear & Greed, funding, VIX, the dollar index and hash rate agree with no date shift. Most come from the same providers, so this confirms how the panel was assembled, not the providers. Daily r/Bitcoin post counts are nearly identical (rank correlation 0.9998).

## Known problems

- **Tweets have gaps and end in March 2023.** There are none from 2020, and only about 100 days a year in 2021 and 2022. The two collections used different keywords and sampling, so counts are not comparable between them. Use tone and shares, not volumes.
- **Sources enter and leave the panel.** The number of measures behind each layer therefore changes over time; `src/divergence/index.py` returns it together with the layer indices.
- **Added after the independent check: the Binance top-trader position ratio has a large pre-ETF gap.** `top_pos_ls` is missing on 315 of 348 calendar days from 31 December 2021 through 13 December 2022 (it is present on 33 days). For the post-ETF panel window, the only missing dates are 20–21 December 2026. The pre-ETF H8 result therefore uses the large-holder layer for much of this period without this measure. The gap comes from the source, not from our processing: on 294 of the 315 days the top-trader fields in the Binance files are still empty, although open interest is present on all 348 days. Binance filled the other 21 days (1–19 January and 7–8 March 2022) on 22 December 2026, after our download. The panel keeps the earlier version and no values were filled. With the new files the main result (H8) changes from −2.02% to −1.89%; the whole change comes from the filled days, which enter the training sample (`src/risk/binance_versions.py`).
- **Binance end-of-day open interest is wrong from 4 March 2024.** Rows in the source files are no longer in time order, so the stored closing value comes from a random time of day. The error exceeds 1% on 401 of 1,096 days in 2024–2026 (19% at most). Daily means of the long/short ratios do not depend on row order, so H8 is not affected. The leverage tests rerun on corrected values lead to the same conclusions. The stored data will be corrected at the final data freeze.
- **The Coinbase premium mostly tracks the USDT/USD rate** after January 2024 (correlation 0.99). It should not be read as a clean measure of US demand.
- **Coin Days Destroyed mixes selling with exchange reshuffling.** Known reshuffles do not drive the thesis results, but single days can be dominated by them.
- **Days end at midnight UTC.** The main risk-forecast result is much weaker when the day ends at other hours; anyone using the panel for daily forecasting should check this.
- **Yahoo closing prices are wrong on about 175 days**, nearly all before 2023 (for example, 14 December 2021 shows −0.3% where Binance and Coinbase both show +3.45%). Since 24 December 2026 the panel uses repaired prices: 188 closes were replaced with the Coinbase close adjusted for the usual gap between the two sources, and one missing day was filled from Binance (`src/market/corrections.py`). After the repair 15 days still look suspicious. The original file is kept as `btc_price_daily_yahoo.parquet`, and every change is logged in `price_corrections.csv`.
- **CFTC reports enter the panel on their publication dates**, including those held back by the 2018–19 and 2025 US government shutdowns and the 2023 ION incident (up to 47 days). The 2025 dates come from the CFTC's published schedule and most 2019 dates from its stated Tuesday and Friday rhythm, so single dates may be off by a day or two. Panels built before 24 December 2026 used these reports too early.
- **Exchange flows are revised.** Coin Metrics changes the last 10 days or so after first publication, sometimes by a lot (17 December 2026: −714 BTC at first, −98,339 BTC ten days later). The panel holds final values, which were not known on the day. Delaying the flows by 10 days does not weaken the main result (−2.2%, p = 0.009).
- **The Coinbase premium misses 46 days in 2025–2026**, because the hourly Binance file it uses has gaps. Rebuilding it from complete 5-minute candles leaves the main result unchanged (−2.0%, p = 0.006). The gaps will be filled at the final data freeze.
- **Language.** Posts were not filtered by language, while the tone model was trained on English. On Bluesky, 85% of posts with a language tag are English, and about half have no tag. Tone for other languages is unreliable.

## Recommended and discouraged uses

Suitable for research on volatility, tail risk, attention and market structure. Not suitable for identifying or profiling individual users, and not evidence that sentiment predicts the direction of prices: in this project it did not.

## People and privacy

The corpora contain public posts written by people who were not asked for consent. For that reason raw texts and account names stay out of the release, and only daily averages are shared. Hand labels, if released, will contain post identifiers and labels without text.

## Maintenance

File checksums are listed in `sumy_danych.csv`, and `python -m src.reproduce --check` verifies a local copy. Several providers revise history, so rebuilding from the sources may not give identical numbers.
