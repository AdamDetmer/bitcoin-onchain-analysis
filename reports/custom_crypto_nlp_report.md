# Benchmark własnego modelu sentymentu krypto (`src/sentiment/custom_crypto.py`)

## 1. StockTwits: podział czasowy (kolejnościowy) vs stary podział losowy
Uwaga metodologiczna: zbiór StockTwits nie zawiera kolumny z datą (`src/text/stocktwits_labeled.py`), więc podział czasowy rozcina zdeduplikowane wpisy sekwencyjnie (pierwsze 80% -> nauka, kolejne 10% -> walidacja, ostatnie 10% -> test).

| Podział | Model | Dokładność (3 kl.) | F1 makro | AUC bull vs bear | Dokładność bull vs bear |
| :--- | :--- | :---: | :---: | :---: | :---: |
| random | **crypto_tfidf (własny CPU)** | 55.42% | 0.5518 | **0.8635** | 78.36% |
| random | **crypto_roberta_ft (własny GPU)** | 59.59% | 0.5834 | **0.8984** | 81.62% |
| random | **twitter-roberta (bazowy)** | 43.75% | 0.4366 | **0.7036** | 65.56% |
| random | **finbert (bazowy)** | 35.12% | 0.2756 | **0.6399** | 60.39% |
| temporal | **crypto_tfidf (temporal)** | 55.55% | 0.5529 | **0.8660** | 78.95% |
| temporal | **crypto_roberta_ft (temporal)** | 59.90% | 0.5851 | **0.9017** | 82.20% |
| temporal | **twitter-roberta (temporal)** | 43.94% | 0.4380 | **0.7035** | 65.33% |
| temporal | **finbert (temporal)** | 34.88% | 0.2733 | **0.6378** | 60.35% |

## 2. Walidacja rynkowa na wspólnych dniach (`min_texts=20`)
Porównanie z `Twitter-RoBERTa` (`twitter_nobots` dla mediów społecznościowych, `twitter` dla Hacker News) bez modyfikowania panelu dziennego (`sentiment_panel.parquet`).

| Korpus | Model | Wspólne dni | Korelacja z F&G (7 dni) | Zwrot dnia t | Zwrot dnia t+1 |
| :--- | :--- | :---: | :---: | :---: | :---: |
| tweets | **crypto_ft_nobots (własny)** | 788 | **+0.151** | +0.144 | +0.054 |
| tweets | **twitter_nobots (bazowy)** | 788 | **+0.152** | +0.178 | +0.057 |
| bluesky | **crypto_ft_nobots (własny)** | 995 | **+0.526** | +0.133 | +0.065 |
| bluesky | **twitter_nobots (bazowy)** | 995 | **+0.609** | +0.186 | +0.058 |
| reddit | **crypto_ft_nobots (własny)** | 329 | **+0.161** | +0.193 | -0.002 |
| reddit | **twitter_nobots (bazowy)** | 329 | **+0.046** | +0.233 | +0.031 |
| hackernews | **crypto_ft_nobots (własny)** | 1057 | **+0.265** | +0.030 | -0.049 |
| hackernews | **twitter (bazowy)** | 1057 | **+0.384** | +0.081 | -0.037 |
