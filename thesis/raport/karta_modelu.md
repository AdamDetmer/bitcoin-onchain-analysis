# Model card: crypto-sentiment student (distilled Twitter-RoBERTa)

Structure follows Mitchell et al., *Model Cards for Model Reporting*.

**In one sentence:** a small classifier that estimates whether the author of a post expects the crypto price to fall, stay flat or rise. It copies a larger language model well, but it did **not** beat its own base model as a daily market sentiment measure, and the thesis does not use it.

## Details

| | |
|---|---|
| Base model | `cardiffnlp/twitter-roberta-base-sentiment-latest` (CC BY 4.0), about 125 million parameters |
| Teacher | `Qwen/Qwen3-4B-Instruct-2507`, zero-shot, soft labels |
| Output | probabilities of bearish, neutral, bullish |
| Training data | about 190,000 posts and headlines written before 1 January 2024 |
| Model selection | 1 January–30 April 2024; epoch 1 was best, later epochs overfit |
| Test data | texts from 1 May 2024 on, after the teacher's estimated knowledge cutoff |
| Input length | up to 128 tokens |

Texts that also occur in the validation or test period were removed from training.

## Intended use

Research on crypto-related English posts and headlines, for example as a fast stand-in for the teacher on millions of texts. It is not a trading signal, and it should not be used to judge individual people.

## Results

**Agreement with the teacher** on texts from May 2024 on (correlation of scores):

| Corpus | Base model | This model |
|---|---|---|
| Bluesky | 0.51 | 0.72 |
| Crypto news | 0.64 | 0.83 |
| Hacker News | 0.52 | 0.75 |
| Reddit | 0.43 | 0.75 |

**Human labels** (StockTwits, 30,000 posts labelled by their authors, not used in training): AUC for bullish against bearish.

| Model | AUC | 95% interval |
|---|---|---|
| Base model | 0.701 | 0.694–0.709 |
| **This model** | **0.765** | 0.759–0.771 |
| Earlier version trained on StockTwits itself | 0.908 | 0.904–0.912 |

On a shared subset of 6,000 posts the teacher reaches 0.802 and this model 0.771. The earlier version is trained on the same source, so its score is not a fair comparison.

**Daily sentiment against the Fear & Greed index** (correlation, May 2024 on):

| Corpus | Base model | This model |
|---|---|---|
| Bluesky | **0.41** | 0.39 |
| Crypto news | **0.29** | 0.25 |
| Hacker News | 0.17 | **0.24** |
| Reddit | **0.16** | 0.11 |

The acceptance rule, fixed before training, required a better result on human labels *and* in most corpora. The first condition was met, the second was not (1 of 4), so the model was rejected for the thesis.

A later attempt pre-trained the base model further on unlabelled crypto posts before the same distillation (`src/sentiment/dapt.py`, December 2026). It reached an AUC of 0.773 on human labels but again beat the base model in only one of the four corpora, so the same rule rejected it.

## Limitations

- It inherits the teacher's mistakes; no hand-labelled test set from the training corpora exists yet.
- StockTwits posts are short and written by traders. Results may differ on long Reddit posts, which are cut at 128 tokens.
- Sarcasm, memes and mixed opinions about several coins were not tested separately.
- The Fear & Greed index is itself partly built from market data, so agreement with it is not proof of accuracy.
- The base model was trained on English, and the training texts were not filtered by language. Quality on other languages was not measured.
