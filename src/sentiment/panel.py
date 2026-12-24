"""Wspólny dzienny panel: cena BTC + wszystkie pobrane miary sentymentu i uwagi.

Źródła, których jeszcze nie pobrano, są pomijane z komunikatem, więc panel
można budować na bieżąco w miarę dochodzenia danych.

Uruchomienie z katalogu głównego repo:
    python -m src.sentiment.panel
"""
import os

import numpy as np
import pandas as pd

RAW = os.path.join("data", "raw")
OUT_PATH = os.path.join("data", "processed", "sentiment_panel.parquet")

SOURCES = {
    "fear_greed": os.path.join(RAW, "sentiment", "fear_greed.parquet"),
    "gdelt": os.path.join(RAW, "sentiment", "gdelt_daily.parquet"),
    "wikipedia": os.path.join(RAW, "sentiment", "wikipedia_pageviews.parquet"),
    "dvol": os.path.join(RAW, "market", "deribit_dvol.parquet"),
    "funding": os.path.join(RAW, "market", "deribit_funding.parquet"),
    "realized_vol": os.path.join(RAW, "market", "btc_realized_vol_daily.parquet"),
    "gdelt_gkg1": os.path.join(RAW, "sentiment", "gdelt_gkg1_daily.parquet"),
    "google_trends": os.path.join(RAW, "sentiment", "google_trends_daily.parquet"),
    "bitfinex_margin": os.path.join(RAW, "market", "bitfinex_margin_daily.parquet"),
    "iv_reconstructed": os.path.join(RAW, "market", "deribit_iv30_reconstructed.parquet"),
    # wieloryby / on-chain, instytucje, kapitał (aktorzy do indeksu rozbieżności, H4)
    "coinmetrics": os.path.join(RAW, "market", "coinmetrics_onchain.parquet"),
    "cftc_cot": os.path.join(RAW, "market", "cftc_cot_daily.parquet"),
    "coinbase_premium": os.path.join(RAW, "market", "coinbase_premium_daily.parquet"),
    "stablecoins": os.path.join(RAW, "market", "stablecoins_daily.parquet"),
    "etf_flows": os.path.join(RAW, "market", "etf_flows_daily.parquet"),
    "kimchi_premium": os.path.join(RAW, "market", "kimchi_premium_daily.parquet"),
    "binance_futures": os.path.join(RAW, "market", "binance_futures_daily.parquet"),
    "deribit_options": os.path.join(RAW, "market", "deribit_options_sentiment.parquet"),
    "blockchain_com": os.path.join(RAW, "market", "blockchain_com_daily.parquet"),
    "bigquery_onchain": os.path.join(RAW, "market", "bigquery_onchain_daily.parquet"),
    # zmienne kontrolne: rynki tradycyjne, makro, niepewność, kalendarz publikacji
    "macro": os.path.join(RAW, "market", "macro_daily.parquet"),
    "macro_releases": os.path.join(RAW, "events", "macro_releases_daily.parquet"),
    "crypto_events": os.path.join(RAW, "events", "crypto_events_daily.parquet"),
    "uncertainty_indices": os.path.join(RAW, "sentiment", "uncertainty_indices_daily.parquet"),
    # instytucje przed ETF-ami i prasa branżowa
    "gbtc_premium": os.path.join(RAW, "market", "gbtc_premium_daily.parquet"),
    "cryptovision": os.path.join(RAW, "sentiment", "cryptovision_daily.parquet"),
    "guardian": os.path.join(RAW, "sentiment", "guardian_daily.parquet"),
    # sentyment tekstów: Twitter-RoBERTa (media społecznościowe), FinBERT (newsy) - src/sentiment/nlp.py;
    # posty bez botów (src/text/bots.py, notebook 06); wersja z botami: nlp_daily.parquet (test odporności)
    "nlp": os.path.join(RAW, "sentiment", "nlp_daily_nobots.parquet"),
    # stare zrzuty Wikipedii z sufiksem _legacy: inna metoda (z botami), nie mieszamy z nowym API
    "wikipedia_legacy": os.path.join(RAW, "sentiment", "wikipedia_legacy_daily.parquet"),
}
PRICE_PATH = os.path.join(RAW, "market", "btc_price_daily.parquet")
REDDIT_DIR = os.path.join(RAW, "text", "reddit")
CDD_LIVE = os.path.join(RAW, "market", "bgeometrics_cdd_daily.parquet")


def _load_price() -> pd.DataFrame:
    if not os.path.exists(PRICE_PATH):
        raise FileNotFoundError(f"Brak {PRICE_PATH} - uruchom najpierw: python -m src.market.price")
    df = pd.read_parquet(PRICE_PATH)
    df["log_return"] = np.log(df["price"]).diff()
    # zakres dzienny high-low: prosta miara zmienności w ciągu dnia (Parkinson)
    df["range_vol"] = np.log(df["high"] / df["low"])
    return df


def build_panel() -> pd.DataFrame:
    panel = _load_price()
    print(f"cena: {panel['date'].min():%Y-%m-%d} - {panel['date'].max():%Y-%m-%d}")

    for name, path in SOURCES.items():
        if not os.path.exists(path):
            print(f"{name}: brak pliku, pomijam ({path})")
            continue
        df = pd.read_parquet(path)
        if name == "fear_greed":
            df = df.drop(columns="fng_class")
        if name == "funding":
            df = df.drop(columns="funding_obs")
        if name == "realized_vol":
            df = df.drop(columns="n_obs")       # rv i rv_bv (odporna na skoki) z 5-min świec Binance
        if name == "kimchi_premium":
            df = df.drop(columns="usd_krw")
        if name == "coinbase_premium":
            df = df.drop(columns="coinbase_premium_hours")
        if name == "iv_reconstructed":
            df = df.drop(columns=["option_trades", "atm_trades", "expiries"])
        if name == "gdelt_gkg1":
            df = df.drop(columns="gkg1_total_articles")
        if name == "google_trends":
            df = df.drop(columns="gt_windows")
        if name == "binance_futures":
            df = df.drop(columns="metrics_obs")
        if name == "deribit_options":
            df = df.drop(columns="option_trades")
        if name == "blockchain_com":
            df = df.drop(columns="difficulty")
        if name == "bigquery_onchain":   # CoinMetrics też ma fees_btc - rozróżniamy źródło
            df = df.rename(columns={"fees_btc": "fees_btc_bq"})
            if os.path.exists(CDD_LIVE):             # dni po ostatnim odświeżeniu BigQuery (src.market.bgeometrics)
                from src.market.bgeometrics import clean
                live = clean(pd.read_parquet(CDD_LIVE).set_index("date")["cdd_bg"])
                live = live[live.index > df.loc[df["cdd"].notna(), "date"].max()].rename("cdd").reset_index()
                df = pd.concat([df, live], ignore_index=True)
        if name == "gbtc_premium":   # składniki NAV zostają w pliku źródłowym
            df = df.drop(columns=["gbtc_btc_per_share", "btc_usd_at_us_close", "gbtc_nav"])
        if name == "wikipedia_legacy":
            df = df.rename(columns={c: f"{c}_legacy" for c in df.columns if c != "date"})
        panel = panel.merge(df, on="date", how="left")
        print(f"{name}: {df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}" if len(df) else f"{name}: brak danych")

    if os.path.isdir(REDDIT_DIR) and os.listdir(REDDIT_DIR):
        from src.text.reddit import daily_activity, load_reddit
        activity = daily_activity(load_reddit())
        keep = ["date"] + [c for c in activity.columns if c.endswith(("_posts", "_authors"))]
        panel = panel.merge(activity[keep], on="date", how="left")
        print(f"reddit: {activity['date'].min():%Y-%m-%d} - {activity['date'].max():%Y-%m-%d}")
    else:
        print("reddit: brak pobranych postów, pomijam")

    # uwaga w skali logarytmicznej, bo odsłony mają skoki o rzędy wielkości
    for col in [c for c in panel.columns if c.startswith("wiki_") and not c.endswith(("_legacy", "_total"))]:
        panel[f"{col}_log"] = np.log1p(panel[col])
    # zmienność implikowana na cały okres: prawdziwy DVOL od 03.2021, wcześniej rekonstrukcja
    # z transakcji opcjami (skalibrowana na okresie wspólnym, korelacja z DVOL ok. 0,96)
    if {"dvol_close", "dvol_reconstructed"} <= set(panel.columns):
        panel["dvol_combined"] = panel["dvol_close"].fillna(panel["dvol_reconstructed"])
        panel.loc[panel["date"] < "2018-01-01", "dvol_combined"] = np.nan   # 2017: za mało transakcji
    # udział artykułu "Bitcoin" w całym ruchu angielskiej Wikipedii (na milion odsłon)
    if {"wiki_en_bitcoin", "wiki_en_total"} <= set(panel.columns):
        panel["wiki_en_bitcoin_share"] = 1e6 * panel["wiki_en_bitcoin"] / panel["wiki_en_total"]
    return panel


def coverage(panel: pd.DataFrame) -> pd.DataFrame:
    """Dla każdej kolumny: pierwszy i ostatni dzień z danymi oraz odsetek braków w tym zakresie."""
    rows = []
    for col in panel.columns.drop("date"):
        valid = panel.loc[panel[col].notna(), "date"]
        if valid.empty:
            continue
        span = panel[(panel["date"] >= valid.min()) & (panel["date"] <= valid.max())]
        rows.append({
            "kolumna": col,
            "od": valid.min().date(),
            "do": valid.max().date(),
            "braki_w_zakresie_%": round(100 * span[col].isna().mean(), 1),
        })
    return pd.DataFrame(rows)


def main() -> None:
    panel = build_panel()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    panel.to_parquet(OUT_PATH, index=False)
    print(f"\nPanel: {len(panel)} dni, {panel.shape[1] - 1} kolumn -> {OUT_PATH}\n")
    with pd.option_context("display.width", 140, "display.max_rows", 100):
        print(coverage(panel).to_string(index=False))


if __name__ == "__main__":
    main()
