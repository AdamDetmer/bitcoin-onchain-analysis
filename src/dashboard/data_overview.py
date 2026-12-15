"""Panel przeglądu danych: jedna strona HTML z tym, co mamy pobrane.

Strona pokazuje kafelki z liczbami, pokrycie czasowe każdego źródła, mały
wykres każdego szeregu (wspólna oś czasu) i tabelę szczegółów. Jest w pełni
samodzielna (bez internetu), więc można ją wysłać mailem albo otworzyć offline.

Uruchomienie z katalogu głównego repo (po python -m src.update_data):
    python -m src.dashboard.data_overview
"""
import json
import os
from datetime import datetime

import pandas as pd

RAW = os.path.join("data", "raw")
PANEL_PATH = os.path.join("data", "processed", "sentiment_panel.parquet")
OUT_PATH = os.path.join("data", "processed", "przeglad_danych.html")
REDDIT_DIR = os.path.join(RAW, "text", "reddit")

# Źródło -> plik, kolumna czasu, opis. Kolejność = kolejność na stronie.
SOURCES = [
    ("Cena BTC dzienna", "market/btc_price_daily.parquet", "date", "Yahoo Finance, OHLC + wolumen"),
    ("Cena BTC godzinowa", "market/btc_price_hourly.parquet", "ts", "Binance BTC/USDT przez CryptoDataDownload"),
    ("Zmienność zrealizowana", "market/btc_realized_vol_daily.parquet", "date", "z 5-min świec Binance (data.binance.vision)"),
    ("Odsłony Wikipedii", "sentiment/wikipedia_pageviews.parquet", "date", "Wikimedia, 4 artykuły EN + 1 PL"),
    ("Fear & Greed", "sentiment/fear_greed.parquet", "date", "alternative.me, indeks 0-100"),
    ("Funding rate", "market/deribit_funding.parquet", "date", "Deribit BTC-PERPETUAL"),
    ("DVOL", "market/deribit_dvol.parquet", "date", "Deribit, zmienność implikowana 30 dni"),
    ("GDELT (newsy)", "sentiment/gdelt_gkg1_daily.parquet", "date", "ton i udział newsów o BTC, surowe pliki GKG 1.0, 2013 - dziś"),
    ("Google Trends", "sentiment/google_trends_daily.parquet", "date",
     "wyszukiwania hasła „bitcoin”, cały świat; 30 okien dziennych sklejonych do skali miesięcznej"),
    ("Bitfinex margin", "market/bitfinex_margin_daily.parquet", "date", "pozycje lewarowane long/short"),
    ("CoinMetrics on-chain", "market/coinmetrics_onchain.parquet", "date", "przepływy na giełdy, BTC na giełdach, MVRV, adresy"),
    ("CFTC – instytucje na CME", "market/cftc_cot_weekly.parquet", "report_date", "tygodniowe pozycje zarządzających aktywami i funduszy lewarowanych"),
    ("Premia Coinbase", "market/coinbase_premium_daily.parquet", "date", "cena Coinbase (USD) vs Binance (USDT), średnia dzienna"),
    ("Stablecoiny", "market/stablecoins_daily.parquet", "date", "podaż wszystkich stablecoinów, USDT, USDC (DefiLlama)"),
    ("Przepływy ETF", "market/etf_flows_daily.parquet", "date", "dzienne przepływy netto do spotowych ETF-ów na BTC (Farside), dni sesji"),
    ("Kimchi premium", "market/kimchi_premium_daily.parquet", "date", "cena BTC w Korei (Upbit, KRW) vs świat - entuzjazm azjatyckiego tłumu"),
    ("Binance futures", "market/binance_futures_daily.parquet", "date",
     "otwarte pozycje, long/short największych traderów vs wszystkich kont, funding"),
    ("Opcje Deribit: put/call i skośność", "market/deribit_options_sentiment.parquet", "date",
     "z transakcji opcjami: proporcja putów do callów, skośność 25 delta"),
    ("Sieć i górnicy (blockchain.com)", "market/blockchain_com_daily.parquet", "date",
     "hashrate, przychody górników, mempool, UTXO; hash ribbons, Puell multiple"),
    ("Makro i niepewność", "market/macro_daily.parquet", "date",
     "S&P 500, Nasdaq, VIX, MOVE, DXY, złoto, ropa, 10Y; EPU, GPR; Coinbase i MSTR"),
    ("Kalendarz publikacji makro", "events/macro_releases.parquet", "date",
     "pierwsze publikacje CPI, NFP, PCE, PKB z ALFRED"),
    ("Wieloryby i wiek monet (BigQuery)", "market/bigquery_onchain_daily.parquet", "date",
     "pełny blockchain: transakcje >= 1000 BTC, Coin Days Destroyed, wydatki LTH, SOPR"),
    ("Kalendarz zdarzeń krypto","events/crypto_events.parquet", "date",
     "halvingi, włamania, upadki, regulacje, adopcja (Farzulla 2026 + własna lista 2012-2025)"),
    ("Indeksy niepewności z tekstów", "sentiment/uncertainty_indices_daily.parquet", "date",
     "UCRY, ICEA, CBDC, NFT (Lucey i in., tygodniowe) oraz TEU/TMU z Twittera (dzienne, do 04.2023)"),
    ("Premia GBTC", "market/gbtc_premium_daily.parquet", "date",
     "cena GBTC vs wartość posiadanych BTC (raporty SEC) - instytucje przed ETF-ami"),
    ("The Guardian (prasa głównego nurtu)", "sentiment/guardian_daily.parquet", "date",
     "liczba artykułów o BTC i krypto oraz udział na 1000 artykułów; pełne teksty od 2011"),
    ("CryptoVision (newsy branżowe)", "sentiment/cryptovision_daily.parquet", "date",
     "liczba i udział newsów o BTC w portalach krypto (Mendeley, CC BY 4.0)"),
    ("Komunikaty FOMC", "text/fomc_statements.parquet", "date", "pełne teksty decyzji Fedu (korpus do analizy tonu)"),
    ("Zmienność implikowana (rekonstrukcja)", "market/deribit_iv30_reconstructed.parquet", "date",
     "ATM 30 dni z transakcji opcjami Deribit, sprzed DVOL"),
]

# Częstotliwość źródeł innych niż dzienne: (częstotliwość do liczenia braków, jednostka)
FREQ = {
    "Cena BTC godzinowa": ("h", "godzin"),
    "Przepływy ETF": ("B", "dni sesji"),          # dni robocze; święta w USA zawyżają braki o ok. 4%
    "CFTC – instytucje na CME": ("W-TUE", "raportów"),
    "Komunikaty FOMC": (None, "komunikatów"),
    "Kalendarz publikacji makro": (None, "publikacji"),
    "Kalendarz zdarzeń krypto": (None, "zdarzeń"),
    "Premia GBTC": ("B", "dni sesji"),
}

# Kolumna panelu -> (tytuł wykresu, jednostka, mnożnik, skala logarytmiczna, liczba miejsc po przecinku)
SERIES = [
    ("price", "Cena BTC", "USD", 1, True, 0),
    ("fng_value", "Fear & Greed", "pkt", 1, False, 0),
    ("wiki_en_bitcoin", "Odsłony artykułu „Bitcoin” (EN)", "dziennie", 1, True, 0),
    ("gt_bitcoin", "Google Trends: wyszukiwania „bitcoin” (skala miesięczna, 100 = szczyt)", "pkt", 1, True, 1),
    ("dvol_close", "DVOL – zmienność implikowana", "%", 1, False, 1),
    ("dvol_combined", "Zmienność implikowana 2018–dziś (DVOL + rekonstrukcja sprzed 03.2021)", "%", 1, False, 1),
    ("funding_8h_mean", "Funding rate (stopa 8 h)", "%", 100, False, 3),
    ("rv", "Zmienność zrealizowana (dzienna)", "%", 100, False, 2),
    ("gdelt_tone", "Ton newsów (GDELT)", "pkt", 1, False, 2),
    ("gdelt_attention", "Udział newsów o BTC (GDELT)", "‰", 1000, False, 3),
    ("gkg1_tone", "Ton newsów o BTC (GDELT)", "pkt", 1, False, 2),
    ("gkg1_attention", "Udział newsów o BTC we wszystkich newsach (GDELT)", "‰", 1000, False, 3),
    ("ex_netflow_btc", "Saldo przepływów BTC na giełdy (napływ − odpływ)", "BTC", 1, False, 0),
    ("ex_supply_share", "Udział BTC trzymanych na giełdach", "%", 100, False, 2),
    ("mvrv", "MVRV – wartość rynkowa / zrealizowana", "×", 1, True, 2),
    ("cot_assetmgr_net_pct", "Pozycja netto zarządzających aktywami na CME (% otwartych kontraktów)", "%", 1, False, 1),
    ("cot_levfund_net_pct", "Pozycja netto funduszy lewarowanych na CME (% otwartych kontraktów)", "%", 1, False, 1),
    ("coinbase_premium_pct", "Premia Coinbase", "%", 1, False, 3),
    ("stable_total_usd", "Podaż stablecoinów", "mld USD", 1e-9, True, 1),
    ("kimchi_premium_pct", "Kimchi premium (Korea vs świat)", "%", 1, False, 2),
    ("etf_flow_cum_musd", "Skumulowany napływ do spotowych ETF-ów na BTC", "mld USD", 1e-3, False, 1),
    ("margin_long_share", "Udział longów w pozycjach lewarowanych (Bitfinex)", "%", 100, False, 1),
    ("whale_crowd_gap", "Binance: duzi traderzy vs tłum (log long/short top − wszyscy)", "pkt", 1, False, 3),
    ("oi_usd", "Binance: otwarte pozycje na kontraktach BTCUSDT", "mld USD", 1e-9, False, 2),
    ("skew_25d", "Opcje: skośność 25 delta (puty − calle)", "pkt", 1, False, 1),
    ("pc_ratio_amount", "Opcje: put/call (wolumen)", "×", 1, True, 2),
    ("hashrate_ths", "Hashrate sieci", "EH/s", 1e-6, True, 1),
    ("puell_multiple", "Puell multiple (przychód górników / średnia roczna)", "×", 1, True, 2),
    ("vix", "VIX – strach na rynku akcji", "pkt", 1, False, 1),
    ("dxy", "Indeks dolara (DXY)", "pkt", 1, False, 1),
    ("sp500", "S&P 500", "pkt", 1, True, 0),
    ("epu_daily", "Niepewność polityki gospodarczej USA (EPU, dzienny)", "pkt", 1, True, 0),
    ("gpr_daily", "Ryzyko geopolityczne (GPR, dzienny)", "pkt", 1, True, 0),
    ("whale_tx_1k", "Transakcje wielorybów (>= 1000 BTC) dziennie", "szt.", 1, False, 0),
    ("asopr", "aSOPR – czy wydawane monety idą z zyskiem (> 1) czy ze stratą (< 1)", "×", 1, False, 3),
    ("cdd", "Coin Days Destroyed – ruch starych monet", "mln dni-BTC", 1e-6, True, 2),
    ("lth_spent_share", "Udział monet starszych niż 155 dni w wydanych BTC", "%", 100, False, 1),
    ("gbtc_premium_pct","Premia GBTC względem wartości BTC (instytucje przed ETF)", "%", 1, False, 1),
    ("ucry_policy", "Niepewność regulacyjna krypto (UCRY Policy, tygodniowy)", "pkt", 1, False, 1),
    ("teu_sca", "Niepewność gospodarcza z Twittera (TEU-SCA)", "pkt", 1, True, 0),
    ("cv_btc_share", "Udział newsów o BTC w portalach krypto (CryptoVision)", "%", 100, False, 1),
    ("snt_social", "Sentyment mediów społecznościowych (tweety, Reddit, Bluesky; z-score)", "pkt", 1, False, 2),
    ("snt_cryptovision", "Sentyment newsów krypto (FinBERT, CryptoVision)", "pkt", 1, False, 2),
    ("guardian_btc_share","Artykuły o BTC w The Guardian (na 1000 artykułów, dziennie)", "‰", 1, False, 2),
]


def _inventory() -> list[dict]:
    rows = []
    for name, rel, tcol, desc in SOURCES:
        path = os.path.join(RAW, rel)
        if not os.path.exists(path):
            rows.append({"name": name, "desc": desc, "status": "brak", "file": rel})
            continue
        df = pd.read_parquet(path)
        t = pd.to_datetime(df[tcol])
        freq, unit = FREQ.get(name, ("D", "dni"))
        missing = None
        if freq is not None:      # dla zdarzeń (np. FOMC) braki nie mają sensu
            expected = len(pd.date_range(t.min(), t.max(), freq=freq))
            missing = round(max(0.0, 100 * (1 - t.nunique() / expected)), 1)
        rows.append({
            "name": name, "desc": desc, "status": "ok", "file": rel,
            "start": f"{t.min():%Y-%m-%d}", "end": f"{t.max():%Y-%m-%d}",
            "n": int(len(df)), "unit": unit,
            "cols": int(df.shape[1] - 1),
            "missing": missing,
            "mb": round(os.path.getsize(path) / 1e6, 2),
        })

    files = sorted(f for f in os.listdir(REDDIT_DIR) if f.endswith(".parquet")) if os.path.isdir(REDDIT_DIR) else []
    if files:
        posts = pd.concat((pd.read_parquet(os.path.join(REDDIT_DIR, f), columns=["created", "subreddit"]) for f in files))
        subs = sorted(posts["subreddit"].unique())
        rows.append({
            "name": "Reddit (posty)", "desc": "arctic_shift: " + ", ".join(f"r/{s}" for s in subs),
            "status": "ok", "file": "text/reddit/",
            "start": f"{posts['created'].min():%Y-%m-%d}", "end": f"{posts['created'].max():%Y-%m-%d}",
            "n": int(len(posts)), "unit": "postów", "cols": len(files),
            "missing": None,
            "mb": round(sum(os.path.getsize(os.path.join(REDDIT_DIR, f)) for f in files) / 1e6, 2),
        })
    else:
        rows.append({"name": "Reddit (posty)", "desc": "arctic_shift", "status": "brak", "file": "text/reddit/"})

    rows.append(_text_folder("Hacker News", "hackernews", "historie i komentarze o Bitcoinie (Algolia)", "wpisów"))
    rows.append(_text_folder("Bluesky", "bluesky", "posty ze słowem „bitcoin” (oficjalne API AT Protocol)", "postów"))
    rows.append(_text_folder("Tweety o Bitcoinie (Kaggle, CC0)", "tweets",
                             "zamiennik danych z X: 2012–2019 (gęsto 05–11.2019) i 02.2021–03.2023", "tweetów"))
    rows.append(_text_folder("The Guardian – teksty", "guardian",
                             "pełne teksty artykułów o krypto, 2011–dziś", "artykułów", only="articles.parquet"))
    rows.append(_text_folder("CryptoVision – teksty", "cryptovision",
                             "tytuły i leady newsów z 6 portali krypto, 2017–2025", "newsów"))
    return rows


def _text_folder(name: str, folder: str, desc: str, unit: str, only: str | None = None) -> dict:
    """Korpus tekstów zapisany jako pliki parquet (z kolumną created) w data/raw/text/<folder>/."""
    d = os.path.join(RAW, "text", folder)
    files = sorted(f for f in os.listdir(d) if f.endswith(".parquet") and (only is None or f == only))         if os.path.isdir(d) else []
    if not files:
        return {"name": name, "desc": desc, "status": "brak", "file": f"text/{folder}/"}
    created = pd.concat(pd.read_parquet(os.path.join(d, f), columns=["created"])["created"] for f in files)
    return {
        "name": name, "desc": desc, "status": "ok", "file": f"text/{folder}/",
        "start": f"{created.min():%Y-%m-%d}", "end": f"{created.max():%Y-%m-%d}",
        "n": int(len(created)), "unit": unit, "cols": len(files), "missing": None,
        "mb": round(sum(os.path.getsize(os.path.join(d, f)) for f in files) / 1e6, 2),
    }


def _series(panel: pd.DataFrame) -> dict:
    out = {"dates": [f"{d:%Y-%m-%d}" for d in panel["date"]], "series": []}
    for col, title, unit, mult, log, dec in SERIES:
        if col not in panel or panel[col].notna().sum() == 0:
            continue
        vals = (panel[col] * mult).round(dec + 2)
        if log:
            vals = vals.where(vals > 0)
        out["series"].append({
            "key": col, "title": title, "unit": unit, "log": log, "dec": dec,
            "values": [None if pd.isna(v) else float(v) for v in vals],
        })
    reddit_cols = [c for c in panel.columns if c.startswith("reddit_") and c.endswith("_posts")]
    if reddit_cols:
        total = panel[reddit_cols].sum(axis=1, min_count=1)
        out["series"].append({
            "key": "reddit_posts", "title": "Posty na Reddicie (suma subredditów)", "unit": "dziennie",
            "log": False, "dec": 0, "values": [None if pd.isna(v) else float(v) for v in total],
        })
    return out


def build_html() -> str:
    panel = pd.read_parquet(PANEL_PATH)
    inv = _inventory()
    data = {
        "generated": f"{datetime.now():%Y-%m-%d %H:%M}",
        "inventory": inv,
        "panel": {"days": int(len(panel)), "cols": int(panel.shape[1] - 1),
                  "start": f"{panel['date'].min():%Y-%m-%d}", "end": f"{panel['date'].max():%Y-%m-%d}"},
        **_series(panel),
    }
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return TEMPLATE.replace("__DATA__", payload.replace("</", "<\\/"))


TEMPLATE = r"""<!doctype html>
<html lang="pl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Przegląd danych</title>
<style>
:root {
  color-scheme: light;
  --page: #f9f9f7; --surface: #fcfcfb; --ink: #0b0b0b; --ink-2: #52514e; --muted: #898781;
  --grid: #e1e0d9; --axis: #c3c2b7; --ring: rgba(11,11,11,0.10);
  --s1: #2a78d6; --s1-soft: rgba(42,120,214,0.14); --bad: #d03b3b;
}
@media (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) {
    color-scheme: dark;
    --page: #0d0d0d; --surface: #1a1a19; --ink: #f0efec; --ink-2: #c3c2b7; --muted: #898781;
    --grid: #2c2c2a; --axis: #383835; --ring: rgba(255,255,255,0.10);
    --s1: #3987e5; --s1-soft: rgba(57,135,229,0.22); --bad: #e66767;
  }
}
:root[data-theme="dark"] {
  color-scheme: dark;
  --page: #0d0d0d; --surface: #1a1a19; --ink: #f0efec; --ink-2: #c3c2b7; --muted: #898781;
  --grid: #2c2c2a; --axis: #383835; --ring: rgba(255,255,255,0.10);
  --s1: #3987e5; --s1-soft: rgba(57,135,229,0.22); --bad: #e66767;
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--page); color: var(--ink);
  font: 14px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; }
main { max-width: 1120px; margin: 0 auto; padding: 32px 16px 64px; }
h1 { font-size: 24px; margin: 0 0 4px; }
h2 { font-size: 16px; margin: 40px 0 4px; }
.sub { color: var(--ink-2); margin: 0 0 16px; }
.tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-top: 24px; }
.tile, .card { background: var(--surface); border: 1px solid var(--ring); border-radius: 12px; }
.tile { padding: 16px; }
.tile .v { font-size: 28px; font-weight: 600; }
.tile .l { color: var(--ink-2); font-size: 13px; }
.card { padding: 16px; position: relative; }
.grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; }
@media (max-width: 720px) { .grid { grid-template-columns: 1fr; } }
.card h3 { font-size: 14px; margin: 0; font-weight: 600; }
.card .meta { color: var(--muted); font-size: 12px; margin-bottom: 4px; }
svg { display: block; width: 100%; height: auto; overflow: visible; }
svg text { fill: var(--muted); font-size: 11px; font-variant-numeric: tabular-nums; }
.tip { position: absolute; pointer-events: none; background: var(--surface); color: var(--ink);
  border: 1px solid var(--ring); border-radius: 8px; padding: 6px 8px; font-size: 12px;
  box-shadow: 0 2px 8px rgba(0,0,0,0.12); white-space: nowrap; display: none; z-index: 2; }
.tip b { font-weight: 600; }
.table-wrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; font-size: 13px; }
th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--grid); white-space: nowrap; }
th { color: var(--ink-2); font-weight: 600; }
td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
td.desc { white-space: normal; color: var(--ink-2); min-width: 180px; }
td.file { white-space: normal; overflow-wrap: anywhere; color: var(--ink-2); min-width: 160px; }
.missing { color: var(--bad); font-weight: 600; }
footer { color: var(--muted); font-size: 12px; margin-top: 32px; }
</style>
</head>
<body>
<main>
  <h1>Przegląd danych</h1>
  <p class="sub" id="subtitle"></p>
  <section class="tiles" id="tiles"></section>

  <h2>Pokrycie czasowe źródeł</h2>
  <p class="sub">Okres, za jaki każde źródło ma dane. Najedź na pasek, aby zobaczyć dokładne daty i liczbę obserwacji.</p>
  <div class="card" id="coverage"></div>

  <h2>Szeregi w panelu dziennym</h2>
  <p class="sub">Każdy szereg na własnej osi Y, wszystkie na wspólnej osi czasu. Najedź kursorem, aby zobaczyć wartość.</p>
  <div class="grid" id="charts"></div>

  <h2>Szczegóły źródeł</h2>
  <div class="card table-wrap"><table id="table"></table></div>
  <footer id="footer"></footer>
</main>
<script>
const D = __DATA__;
const NS = "http://www.w3.org/2000/svg";
const fmtInt = n => n.toLocaleString("pl-PL");
const el = (tag, attrs = {}, parent) => {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
};
const t = s => Date.parse(s);
const T0 = t(D.dates[0]), T1 = t(D.dates[D.dates.length - 1]);
const years = [];
for (let y = new Date(T0).getUTCFullYear() + 1; y <= new Date(T1).getUTCFullYear(); y++) years.push(y);

// ---- nagłówek i kafelki
const ok = D.inventory.filter(r => r.status === "ok");
document.getElementById("subtitle").textContent =
  `Stan na ${D.generated}. Panel dzienny: ${fmtInt(D.panel.days)} dni × ${D.panel.cols} kolumn (${D.panel.start} – ${D.panel.end}).`;
const find = n => D.inventory.find(r => r.name === n && r.status === "ok");
const tiles = [
  [`${ok.length} / ${D.inventory.length}`, "źródeł pobranych"],
  [fmtInt(D.panel.days), "dni w panelu dziennym"],
  [find("Cena BTC godzinowa") ? fmtInt(find("Cena BTC godzinowa").n) : "–", "godzin notowań BTC"],
  [find("Reddit (posty)") ? fmtInt(find("Reddit (posty)").n) : "0", "postów z Reddita"],
];
document.getElementById("tiles").innerHTML = tiles.map(([v, l]) =>
  `<div class="tile"><div class="v">${v}</div><div class="l">${l}</div></div>`).join("");

// ---- tooltip
function makeTip(card) { const d = document.createElement("div"); d.className = "tip"; card.appendChild(d); return d; }
function placeTip(tip, card, svg, x, y, html) {
  tip.innerHTML = html; tip.style.display = "block";
  const r = svg.getBoundingClientRect(), c = card.getBoundingClientRect();
  const scale = r.width / svg.viewBox.baseVal.width;
  let left = r.left - c.left + x * scale + 12, top = r.top - c.top + y * scale - 12;
  if (left + tip.offsetWidth > c.width - 4) left -= tip.offsetWidth + 24;
  tip.style.left = left + "px"; tip.style.top = Math.max(0, top) + "px";
}

// ---- pokrycie czasowe (oś czasu z paskiem na źródło)
(function coverage() {
  const card = document.getElementById("coverage");
  const W = 1000, L = 190, R = 24, rowH = 30, top = 28, H = top + rowH * D.inventory.length + 8;
  const X = s => L + (t(s) - T0) / (T1 - T0) * (W - L - R);
  const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": "Pokrycie czasowe źródeł danych" }, card);
  years.forEach(y => {
    const x = X(`${y}-01-01`);
    el("line", { x1: x, x2: x, y1: top - 6, y2: H - 8, stroke: "var(--grid)" }, svg);
    el("text", { x, y: top - 12, "text-anchor": "middle" }, svg).textContent = y;
  });
  const tip = makeTip(card);
  D.inventory.forEach((r, i) => {
    const y = top + i * rowH + rowH / 2;
    const name = el("text", { x: 0, y: y + 4 }, svg);
    name.textContent = r.name; name.style.fill = "var(--ink)"; name.style.fontSize = "12.5px";
    if (r.status !== "ok") {
      const m = el("text", { x: L, y: y + 4 }, svg); m.textContent = "jeszcze nie pobrane";
      m.style.fontStyle = "italic"; return;
    }
    const x0 = Math.max(L, X(r.start)), x1 = Math.max(x0 + 4, X(r.end));
    const bar = el("rect", { x: x0, y: y - 6, width: x1 - x0, height: 12, rx: 4, fill: "var(--s1)" }, svg);
    const hit = el("rect", { x: L, y: y - rowH / 2, width: W - L - R, height: rowH, fill: "transparent" }, svg);
    const show = () => {
      bar.setAttribute("fill-opacity", "0.8");
      placeTip(tip, card, svg, x1, y, `<b>${r.name}</b><br>${r.start} – ${r.end}<br>${fmtInt(r.n)} ${r.unit}`);
    };
    hit.addEventListener("mousemove", show);
    hit.addEventListener("mouseleave", () => { bar.removeAttribute("fill-opacity"); tip.style.display = "none"; });
  });
})();

// ---- małe wykresy liniowe
function niceTicks(lo, hi, n = 4) {
  const span = hi - lo || 1, step0 = span / n, mag = 10 ** Math.floor(Math.log10(step0));
  const step = [1, 2, 2.5, 5, 10].map(m => m * mag).find(s => s >= step0);
  const out = []; for (let v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) out.push(+v.toFixed(10));
  return out;
}
function fmtVal(v, dec) {
  return v.toLocaleString("pl-PL", { minimumFractionDigits: dec, maximumFractionDigits: dec });
}
function fmtAxis(v) {
  const a = Math.abs(v);
  if (a >= 1e6) return (v / 1e6).toLocaleString("pl-PL", { maximumFractionDigits: 1 }) + " mln";
  if (a >= 1e3) return (v / 1e3).toLocaleString("pl-PL", { maximumFractionDigits: 1 }) + " tys.";
  return v.toLocaleString("pl-PL", { maximumFractionDigits: 3 });
}
function lineChart(s) {
  const card = document.createElement("div"); card.className = "card";
  const valid = s.values.map((v, i) => [i, v]).filter(([, v]) => v !== null);
  const first = D.dates[valid[0][0]], last = D.dates[valid[valid.length - 1][0]];
  card.innerHTML = `<h3>${s.title}</h3><div class="meta">${s.unit}${s.log ? ", skala logarytmiczna" : ""} · ${first} – ${last} · ${fmtInt(valid.length)} dni</div>`;
  document.getElementById("charts").appendChild(card);

  const W = 520, H = 190, L = 56, R = 12, top = 10, B = 24;
  const X = i => L + (t(D.dates[i]) - T0) / (T1 - T0) * (W - L - R);
  const vals = valid.map(([, v]) => v);
  let lo = Math.min(...vals), hi = Math.max(...vals);
  const f = s.log ? Math.log10 : v => v;
  let ticks;
  if (s.log) {
    ticks = []; for (let e = Math.floor(Math.log10(lo)); e <= Math.ceil(Math.log10(hi)); e++) ticks.push(10 ** e);
    lo = ticks[0]; hi = ticks[ticks.length - 1];
  } else {
    if (lo > 0 && lo < (hi - lo) * 0.5) lo = 0;
    ticks = niceTicks(lo, hi); lo = Math.min(lo, ticks[0]); hi = Math.max(hi, ticks[ticks.length - 1]);
  }
  const Y = v => top + (1 - (f(v) - f(lo)) / (f(hi) - f(lo))) * (H - top - B);
  const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": s.title }, card);
  ticks.forEach(v => {
    el("line", { x1: L, x2: W - R, y1: Y(v), y2: Y(v), stroke: v === 0 ? "var(--axis)" : "var(--grid)" }, svg);
    el("text", { x: L - 6, y: Y(v) + 4, "text-anchor": "end" }, svg).textContent = fmtAxis(v);
  });
  years.filter(y => y % 2 === 0).forEach(y => {
    const x = L + (t(`${y}-01-01`) - T0) / (T1 - T0) * (W - L - R);
    el("text", { x, y: H - 6, "text-anchor": "middle" }, svg).textContent = y;
  });
  let d = "", prev = -2;
  valid.forEach(([i, v]) => { d += (i === prev + 1 ? "L" : "M") + X(i).toFixed(1) + " " + Y(v).toFixed(1); prev = i; });
  el("path", { d, fill: "none", stroke: "var(--s1)", "stroke-width": 1.25, "stroke-linejoin": "round" }, svg);

  const tip = makeTip(card);
  const cross = el("line", { y1: top, y2: H - B, stroke: "var(--axis)", visibility: "hidden" }, svg);
  const dot = el("circle", { r: 4, fill: "var(--s1)", stroke: "var(--surface)", "stroke-width": 2, visibility: "hidden" }, svg);
  const hit = el("rect", { x: L, y: top, width: W - L - R, height: H - top - B, fill: "transparent" }, svg);
  hit.addEventListener("mousemove", ev => {
    const p = svg.createSVGPoint(); p.x = ev.clientX; p.y = ev.clientY;
    const x = p.matrixTransform(svg.getScreenCTM().inverse()).x;
    let best = valid[0], bd = Infinity;
    for (const pt of valid) { const dd = Math.abs(X(pt[0]) - x); if (dd < bd) { bd = dd; best = pt; } }
    const [i, v] = best, cx = X(i), cy = Y(v);
    cross.setAttribute("x1", cx); cross.setAttribute("x2", cx); cross.setAttribute("visibility", "visible");
    dot.setAttribute("cx", cx); dot.setAttribute("cy", cy); dot.setAttribute("visibility", "visible");
    placeTip(tip, card, svg, cx, cy, `${D.dates[i]}<br><b>${fmtVal(v, s.dec)}</b> ${s.unit}`);
  });
  hit.addEventListener("mouseleave", () => {
    tip.style.display = "none"; cross.setAttribute("visibility", "hidden"); dot.setAttribute("visibility", "hidden");
  });
}
D.series.forEach(lineChart);

// ---- tabela
const head = `<tr><th>Źródło</th><th>Opis</th><th>Od</th><th>Do</th><th class="num">Obserwacje</th>
  <th class="num">Braki w zakresie</th><th class="num">Rozmiar</th><th>Plik w data/raw/</th></tr>`;
const body = D.inventory.map(r => r.status !== "ok"
  ? `<tr><td>${r.name}</td><td class="desc">${r.desc}</td><td colspan="5" class="missing">brak – jeszcze nie pobrane</td><td class="file">${r.file}</td></tr>`
  : `<tr><td>${r.name}</td><td class="desc">${r.desc}</td><td>${r.start}</td><td>${r.end}</td>
     <td class="num">${fmtInt(r.n)} ${r.unit}</td><td class="num">${r.missing === null ? "–" : r.missing.toLocaleString("pl-PL") + "%"}</td>
     <td class="num">${r.mb.toLocaleString("pl-PL")} MB</td><td class="file">${r.file}</td></tr>`).join("");
document.getElementById("table").innerHTML = head + body;
document.getElementById("footer").textContent =
  "Wygenerowano skryptem src/dashboard/data_overview.py. Braki w zakresie = odsetek dni (lub godzin) bez danych między pierwszą a ostatnią obserwacją.";
</script>
</body>
</html>
"""


def main() -> None:
    if not os.path.exists(PANEL_PATH):
        raise FileNotFoundError("Brak panelu - uruchom najpierw: python -m src.update_data")
    html = build_html()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Zapisano {OUT_PATH} ({len(html) / 1e6:.1f} MB) - otwórz w przeglądarce.")


if __name__ == "__main__":
    main()
