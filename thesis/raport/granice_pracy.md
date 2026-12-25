# Co należy do pracy, a co jest dodatkiem

Propozycja z 24.12.2026. Ostateczna decyzja należy do autora i promotora.

| Część repozytorium | Rola | Gdzie w pracy |
|---|---|---|
| `src/divergence`, `src/regimes`, `src/risk`, `src/forecast`, `src/macro`, `src/etf`, `src/textinfo` | **rdzeń**: dane dzienne, hipotezy H1, H2, H4–H8 | rozdziały główne |
| `src/meta_risk/event_shock.py`, `asymmetry.py`, `social_shock.py`, `llm_direction.py` | **rdzeń**: reakcje na wydarzenia w oknach 5-minutowych (H3) | rozdział o H3 |
| `src/events/macro_calendar.py`, `crypto_events.py`, `influencers.py`, `telegram_channels.py`, `bluesky_live.py`, `kalshi*.py`, `liquidity.py` | **rdzeń**: źródła i kontrole dla H3 | rozdział o danych i o H3 |
| `src/llm`, `src/sentiment`, `src/text` | **rdzeń**: miary nastrojów, własny model sentymentu, test przecieku w LLM | rozdział o tekstach |
| `src/live` i osobne repozytorium z prognozami | **rdzeń**: test na żywo z prerejestracją | rozdział o H8 |
| `src/risk/leakage_ablation.py` | przestroga metodologiczna na własnych danych | rozdział o metodach albo aneks |
| `src/meta_risk/features.py`, `models.py`, `run.py`, `shadow_judge.py`, `live_dashboard.py` | **aneks**: godzinowy pakiet z przedziałami konformalnymi; nie testuje żadnej z hipotez | aneks techniczny |
| `src/events/x_scraper.py`, `x_webhooks.py`, `x_accounts.py` | **aneks**: gotowe narzędzie do płatnego API X; w pracy nieużywane, bo wymaga opłat | jedno zdanie w kierunkach dalszych badań |
| `src/hourly`, `reports/benchmarks` | **poza pracą**: projekt drugiego zespołu | najwyżej odwołanie w przestrodze metodologicznej |

**Zasada:** do rozdziałów głównych trafia to, co odpowiada na jedną z hipotez H1–H8 i ma test zapisany w `rejestr_testow.csv`. Reszta idzie do aneksu albo poza pracę.

**Czego rdzeń nie używa:** żaden moduł rdzenia nie importuje kodu z `src/hourly` ani nie korzysta z płatnego API X (nasłuch Bluesky umie opcjonalnie wysłać powiadomienie przez `x_webhooks.py`, ale nie wpływa to na dane). Aneks można więc usunąć bez zmiany wyników.
