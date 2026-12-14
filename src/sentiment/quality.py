"""Raport jakości danych panelu dziennego.

Dla każdej kolumny w jej własnym zakresie dat:
- odsetek braków i najdłuższa luka (w dniach),
- skoki: dni, w których dzienna zmiana jest skrajna względem typowej
  (odporny z-score > PROG, liczony z mediany i MAD, więc same skoki go nie zawyżają),
- znane ograniczenia źródeł (zmiany metodologii, opóźnienia publikacji) - lista ręczna.

Skok nie musi być błędem (krach z 12.03.2020 to prawdziwy ruch), ale każdy warto
obejrzeć przed modelowaniem. Raport zapisuje się do data/processed/raport_jakosci_danych.md.

Uruchomienie z katalogu głównego repo (po python -m src.update_data):
    python -m src.sentiment.quality
"""
import os
from datetime import datetime

import numpy as np
import pandas as pd

PANEL_PATH = os.path.join("data", "processed", "sentiment_panel.parquet")
OUT_PATH = os.path.join("data", "processed", "raport_jakosci_danych.md")
THRESHOLD = 10.0          # odporny z-score zmiany dziennej uznawany za skok
TOP_SPIKES = 5

# kolumny pochodne (logarytmy, sumy skumulowane itp.) pomijamy - mają te same problemy co źródłowe
SKIP_SUFFIXES = ("_log", "_cum_musd", "_share", "_chg7_pct", "_chg30_pct", "_ret", "_chg1_pct")
SKIP_PREFIXES = ("release_", "event_")   # flagi 0/1 - skoki nie mają sensu
SKIP = {"open", "high", "low", "log_return", "range_vol", "us_session", "miner_capitulation",
        "days_since_halving", "gbtc_is_etf"}

NOTES = {
    "Wikipedia": "Nowe API od 07.2015 liczy tylko ludzi; ogólny ruch na Wikipedii spada w czasie - "
                 "używać udziału w ruchu (wiki_en_bitcoin_share), nie surowych odsłon.",
    "GDELT": "Pokrycie GDELT rośnie z ok. 10 tys. (2013) do ponad 200 tys. artykułów dziennie - "
             "liczba artykułów nie jest porównywalna w czasie, używać udziału (gkg1_attention). "
             "Artykuł o BTC = 'bitcoin' w organizacjach, tematach lub URL (bez pełnego tekstu). "
             "Brak 24 dni, których nie ma na serwerze GDELT (404), w tym luka 14.06-01.07.2025 "
             "(awaria GDELT) - w modelach uzupełniać tylko krótkie luki albo pomijać te dni.",
    "Google Trends": "Ręcznie pobrane okna dzienne (8 mies., nakładka 2 mies.) przeskalowane do szeregu "
                     "miesięcznego; wartości dzienne mogą przekraczać 100 (szczyt 12.2017: ok. 200). "
                     "Google zaokrągla do liczb całkowitych, więc lata 2012-2016 (wartości 0-5) są mało precyzyjne.",
    "Zmienność zrealizowana": "Z danych godzinowych Binance (od 08.2017); dni z mniej niż 20 godzinami "
                              "danych mają brak (przerwy techniczne Binance).",
    "DVOL": "Indeks istnieje od 24.03.2021. Dla wcześniejszych lat: rekonstrukcja ATM 30 dni "
            "z transakcji opcjami (dvol_reconstructed), skalibrowana na okresie wspólnym.",
    "Funding": "Deribit od 04.2019. Przed 2019 brak darmowego źródła (BitMEX zamknięty 09.2026); "
               "zamiennik: pozycje lewarowane Bitfinex (margin_long_share) od 11.2016.",
    "Bitfinex margin": "Udział longów rośnie z ok. 55% (2018) do 99,7% (2026): od 2022 shorty praktycznie "
                       "zniknęły z marginesu Bitfinexa (przeniosły się na kontrakty perpetual). Udział jako "
                       "miara sentymentu ma sens głównie w latach 2017-2021; później używać fundingu Deribit "
                       "albo zmian wielkości longów w BTC.",
    "Premia Coinbase": "Porównanie USD (Coinbase) z USDT (Binance): zawiera odchylenie kursu USDT od dolara; "
                       "pojedyncze skrajne dni to zwykle awarie giełd lub odklejenie USDT.",
    "CFTC": "Raport ze stanu na wtorek publikowany w piątek - w danych dziennych wartość dostępna "
            "od dnia publikacji (bez zaglądania w przyszłość).",
    "Przepływy ETF": "Tylko dni sesji w USA (od 11.01.2024); znane po zamknięciu giełdy w USA - "
                     "w prognozach używać z opóźnieniem 1 dnia.",
    "CoinMetrics": "Ostatnie 1-2 dni mają status 'flash' (wstępne) i mogą zostać skorygowane.",
    "Binance futures": "Proporcje long/short od 09.2020 (wcześniej brak archiwum), funding od 01.2020. "
                       "'Najwięksi traderzy' = top 20% kont wg salda na Binance, nie wieloryby on-chain. "
                       "Proporcje największych traderów (top_pos_ls, top_acc_ls, whale_crowd_gap) mają lukę "
                       "31.12.2021-13.12.2022 (w archiwum Binance same zera) - proporcja wszystkich kont jest pełna.",
    "Opcje Deribit": "Put/call i skośność 25 delta z transakcji (nie z kwotowań), więc dzień do dnia są "
                     "zaszumione - w modelach używać średnich kroczących (np. 7 dni). 2017: mało transakcji.",
    "blockchain.com": "Puell multiple w latach 2009-2011 nie ma sensu (przychody bliskie zera). "
                      "Mempool od 06.2016.",
    "Makro": "Rynki w USA tylko w dni sesji - wartości z weekendów przeniesione z piątku (us_session = 0). "
             "EPU i GPR liczone z artykułów prasowych danego dnia, publikowane następnego dnia.",
    "Kalendarz makro": "Daty pierwszych publikacji z ALFRED; brak prognoz konsensusu, więc 'surprise_proxy' "
                       "to odchylenie od średniej 6 poprzednich odczytów, a nie prawdziwe zaskoczenie rynku.",
    "Kalendarz zdarzeń krypto": "2019-2025 z listy Farzulla (2026, MIT), 2012-2018 i dodatki - własna lista "
                                "z datami do sprawdzenia w źródle przed użyciem w pracy. Część zdarzeń wypadła "
                                "wieczorem w USA (następny dzień UTC) - w event study okno co najmniej [0, +1].",
    "Indeksy niepewności (UCRY, ICEA, CBDC, NFT)": "Tygodniowe, do 12.2024 (autorzy aktualizują co jakiś czas); "
                                                   "wartość tygodnia obowiązuje od następnego poniedziałku. "
                                                   "TEU/TMU z Twittera kończą się 04.2023 (zamknięcie darmowego API X).",
    "Premia GBTC": "BTC na akcję z raportów kwartalnych SEC, między nimi interpolacja; przed 2018 cofnięte "
                   "z opłatą 2%. Ceny Yahoo sprzed 31.07.2024 skorygowane o wydzielenie Mini Trust "
                   "(współczynnik ok. 0,90). Od 11.01.2024 ETF - premia ok. 0, szereg bez informacji.",
    "BigQuery (wieloryby, SOPR)": "Transakcje wielorybów = łączna wartość wyjść >= 1000 BTC, z resztą wracającą do "
                                  "nadawcy (także wewnętrzne przelewy giełd). SOPR przybliżony cenami dziennymi; "
                                  "monety sprzed pierwszej ceny BTC (08.2010) pominięte. Od 2023 bardzo dużo drobnych "
                                  "transakcji (Ordinals, Runes) - liczba transakcji nieporównywalna z wcześniejszymi latami.",
    "The Guardian": "Zapytanie szerokie (bitcoin, kryptowaluty, blockchain, ethereum, stablecoiny); artykuły o BTC "
                    "wybierane po słowie 'bitcoin' w tekście. Średnio 0,3 artykułu o BTC dziennie - szereg rzadki, "
                    "do modeli raczej sumy tygodniowe lub miesięczne. Teksty tylko do analizy (warunek klucza).",
    "Sentyment tekstów (NLP)": "Gotowe modele: Twitter-RoBERTa (media społecznościowe) i FinBERT (newsy), wybrane "
                               "walidacją rynkową (korelacja z Fear & Greed); CryptoBERT odrzucony - trenowany na "
                               "StockTwits, na innych danych najsłabszy. Maks. 3000 losowych tekstów dziennie na korpus, "
                               "dni z < 20 tekstami = brak. snt_social łączy tweety, Reddit i Bluesky (z-score względem "
                               "przeszłości); luka 2020-2023 do uzupełnienia zrzutami Reddita.",
    "Tweety (Kaggle)":"Dwa zbiory CC0 o różnym sposobie zbierania: 2012-04.2019 rzadka próbka historyczna "
                       "(kilkadziesiąt tys. miesięcznie), 05-11.2019 strumień (ok. 2 mln miesięcznie), "
                       "02.2021-03.2023 (50-490 tys. miesięcznie); brak 12.2019-01.2021 i po 03.2023. "
                       "Liczba tweetów nieporównywalna w czasie - do modeli tylko ton i udziały.",
    "CryptoVision": "Skład portali zmienia się w czasie (CryptoPanic tylko 2017-2020, Blockworks od 2021, "
                    "CryptoNews od 2023), więc liczba newsów nie jest porównywalna - używać udziału cv_btc_share. "
                    "Koniec zbioru: 08.2025.",
}


def _longest_gap(s: pd.Series) -> int:
    missing = s.isna()
    if not missing.any():
        return 0
    runs = (missing != missing.shift()).cumsum()
    return int(missing.groupby(runs).sum().max())


def column_report(panel: pd.DataFrame, col: str) -> dict | None:
    s = panel.set_index("date")[col]
    valid = s.dropna()
    if len(valid) < 30:
        return None
    span = s.loc[valid.index.min():valid.index.max()]
    # zmiana dzienna: log-różnica dla szeregów dodatnich, zwykła różnica dla pozostałych
    positive = (valid > 0).all()
    change = np.log(span).diff() if positive else span.diff()
    change = change.replace([np.inf, -np.inf], np.nan).dropna()
    med = change.median()
    mad = 1.4826 * (change - med).abs().median()
    spikes = pd.Series(dtype=float)
    reversals = []
    if mad > 0:
        z = (change - med) / mad
        spikes = z[z.abs() > THRESHOLD].sort_values(key=np.abs, ascending=False)
        # skok z odbiciem: w ciągu 1-3 dni zmiana o przeciwnym znaku i podobnej wielkości
        # (wartość wraca do poprzedniego poziomu) - typowy ślad błędu w danych, nie prawdziwego ruchu
        for d, zd in spikes.items():
            after = z.loc[d + pd.Timedelta(days=1): d + pd.Timedelta(days=3)]
            if ((np.sign(after) == -np.sign(zd)) & (after.abs() >= 0.5 * abs(zd))
                    & (after.abs() <= 2 * abs(zd))).any():
                reversals.append(d)
    return {
        "kolumna": col,
        "od": f"{valid.index.min():%Y-%m-%d}",
        "do": f"{valid.index.max():%Y-%m-%d}",
        "braki_%": round(100 * span.isna().mean(), 1),
        "najdłuższa_luka_dni": _longest_gap(span),
        "skoki": int(len(spikes)),
        "największe_skoki": ", ".join(f"{d:%Y-%m-%d} ({z:+.0f})" for d, z in spikes.head(TOP_SPIKES).items()),
        "skoki_z_odbiciem": int(len(reversals)),
        "podejrzane_dni": ", ".join(f"{d:%Y-%m-%d}" for d in sorted(reversals)[:TOP_SPIKES]),
    }


def build_report(panel: pd.DataFrame) -> pd.DataFrame:
    cols = [c for c in panel.columns
            if c != "date" and c not in SKIP and not c.endswith(SKIP_SUFFIXES)
            and not c.startswith(SKIP_PREFIXES)
            and pd.api.types.is_numeric_dtype(panel[c])]
    rows = [r for c in cols if (r := column_report(panel, c)) is not None]
    return pd.DataFrame(rows)


def to_markdown(rep: pd.DataFrame, panel: pd.DataFrame) -> str:
    lines = [
        "# Raport jakości danych",
        "",
        f"Wygenerowano {datetime.now():%Y-%m-%d %H:%M} skryptem `src/sentiment/quality.py`. "
        f"Panel: {len(panel)} dni ({panel['date'].min():%Y-%m-%d} – {panel['date'].max():%Y-%m-%d}), "
        f"{len(rep)} sprawdzonych kolumn.",
        "",
        f"**Skok** = dzień, w którym zmiana dzienna przekracza {THRESHOLD:.0f} odpornych odchyleń "
        "standardowych (mediana i MAD). Liczba w nawiasie to ten z-score. Skok nie oznacza błędu, "
        "ale każdy warto sprawdzić przed modelowaniem.",
        "",
        "## Kolumny",
        "",
        "**Skok z odbiciem** = skok, po którym w ciągu 1–3 dni wartość wraca do poprzedniego poziomu "
        "(zmiana o przeciwnym znaku i podobnej wielkości). To typowy ślad błędu w danych — te dni "
        "trzeba sprawdzić w pierwszej kolejności. W gładkich szeregach (np. podaż stablecoinów) "
        "nawet zwykłe zmiany dają wysoki z-score, więc tam liczy się głównie ta kolumna.",
        "",
        "Zastrzeżenie: szeregi, które z natury wracają do średniej (premia Coinbase, funding, DVOL, "
        "Fear & Greed), mają odbicia także przy prawdziwych zdarzeniach (np. DVOL 05.08.2024) — "
        "tam odbicie nie oznacza błędu. Najbardziej podejrzane są odbicia w szeregach poziomów: "
        "podaż stablecoinów, BTC na giełdach, liczba adresów, odsłony.",
        "",
        "| Kolumna | Od | Do | Braki | Najdłuższa luka (dni) | Skoki | Skoki z odbiciem | Podejrzane dni | Największe skoki |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | --- | --- |",
    ]
    for r in rep.sort_values(["skoki_z_odbiciem", "skoki"], ascending=False).to_dict("records"):
        lines.append(f"| `{r['kolumna']}` | {r['od']} | {r['do']} | {r['braki_%']:.1f}% | "
                     f"{r['najdłuższa_luka_dni']} | {r['skoki']} | {r['skoki_z_odbiciem']} | "
                     f"{r['podejrzane_dni'] or '–'} | {r['największe_skoki'] or '–'} |")
    lines += ["", "## Znane ograniczenia źródeł", ""]
    lines += [f"- **{k}:** {v}" for k, v in NOTES.items()]
    return "\n".join(lines) + "\n"


def main() -> None:
    panel = pd.read_parquet(PANEL_PATH)
    rep = build_report(panel)
    md = to_markdown(rep, panel)
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        f.write(md)
    print(f"Raport: {len(rep)} kolumn, {int((rep['skoki'] > 0).sum())} z co najmniej jednym skokiem -> {OUT_PATH}")
    with pd.option_context("display.width", 160, "display.max_colwidth", 70, "display.max_rows", 100):
        cols = ["kolumna", "braki_%", "skoki", "skoki_z_odbiciem", "podejrzane_dni"]
        print(rep.sort_values(["skoki_z_odbiciem", "skoki"], ascending=False)[cols].head(20).to_string(index=False))


if __name__ == "__main__":
    main()
