"""Rejestr kluczowych kont X (Twitter) dla analizy BTC oraz klasyfikator tematyczny wpisów.

Konta pogrupowane są według warstw rynku używanych w projekcie (instytucje, wieloryby,
makro/regulacje, newsy rynkowe, liderzy opinii), co pozwala od razu wiązać bieżące wpisy
z sygnałami sentymentu i zdarzeniami rynkowymi.
"""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass


@dataclass(frozen=True)
class AccountSpec:
    handle: str
    layer: str
    role: str
    always_btc: bool = False
    priority: str = "normal"


# 14 głównych kont z największym wpływem na BTC / zmienność krótkoterminową
CORE_ACCOUNTS: tuple[AccountSpec, ...] = (
    # Liderzy opinii i polityka
    AccountSpec("elonmusk", "influencer", "Tesla/X - sentyment detaliczny i skoki zmienności"),
    AccountSpec("realDonaldTrump", "makro_regulacje", "Polityka USA, cła, rezerwa strategiczna BTC"),
    # Instytucje i ETF-y
    AccountSpec("saylor", "instytucje", "Michael Saylor - Strategy (zakupy BTC)", always_btc=True, priority="high"),
    AccountSpec("Strategy", "instytucje", "Strategy (MicroStrategy) - komunikaty 8-K i zakupy BTC", always_btc=True, priority="high"),
    AccountSpec("CathieDWood", "instytucje", "ARK Invest (ARKB spot BTC ETF)"),
    AccountSpec("BlackRock", "instytucje", "BlackRock (IBIT spot BTC ETF)"),
    # Giełdy i branża krypto
    AccountSpec("cz_binance", "branza", "Changpeng Zhao - Binance / rynek krypto", always_btc=True),
    AccountSpec("brian_armstrong", "branza", "CEO Coinbase - regulacje USA i adopcja", always_btc=True),
    # Regulacje i banki centralne
    AccountSpec("SECGov", "makro_regulacje", "SEC - decyzje ETF, pozwy i regulacje", priority="high"),
    AccountSpec("federalreserve", "makro_regulacje", "Fed - stopy procentowe, FOMC, płynność USD", priority="high"),
    # Agregatory newsów i przepływy wielorybów (czas rzeczywisty)
    AccountSpec("WatcherGuru", "rynek_news", "Szybkie newsy krypto i makro", priority="high"),
    AccountSpec("tier10k", "rynek_news", "Błyskawiczne nagłówki krypto/makro (DB)", priority="high"),
    AccountSpec("DeItaone", "rynek_news", "Walter Bloomberg - nagłówki makro, Fed, geopolityka", priority="high"),
    AccountSpec("whale_alert", "wieloryby", "Duże transfery on-chain na/z giełd", always_btc=True, priority="high"),
)

# Dodatkowe konta on-chain / analityczne (włączane flagą --all-accounts)
EXTENDED_ACCOUNTS: tuple[AccountSpec, ...] = (
    AccountSpec("lookonchain", "wieloryby", "Śledzenie portfeli wielorybów i funduszy", always_btc=True),
    AccountSpec("arkham", "wieloryby", "Arkham Intelligence - etykietowanie przepływów", always_btc=True),
    AccountSpec("glassnode", "wieloryby", "Analizy on-chain BTC", always_btc=True),
    AccountSpec("BitcoinMagazine", "rynek_news", "Wiadomości i adopcja Bitcoin", always_btc=True),
)

ACCOUNTS_BY_HANDLE: dict[str, AccountSpec] = {
    spec.handle.lower(): spec for spec in (*CORE_ACCOUNTS, *EXTENDED_ACCOUNTS)
}

BTC_WORDS = re.compile(
    r"\b(bitcoin|btc|₿|crypto\w*|blockchain|satoshi|sats|hodl|stablecoin\w*|"
    r"digital (asset|gold|currency)|strategic (bitcoin )?reserve|ibit|fbtc|arkb|gbtc|"
    r"halving|mempool|lightning network|coinbase|binance|microstrategy|mstr|etf)\b",
    re.I,
)

MACRO_WORDS = re.compile(
    r"\b(fomc|fed|federal reserve|powell|cpi|pce|inflation|rate cut|rate hike|"
    r"interest rate|treasury|yield|tariff|tariffs|sec|gensler|cftc|liquidity|qe|qt)\b",
    re.I,
)

EVENT_PATTERNS: dict[str, re.Pattern[str]] = {
    "etf": re.compile(r"\b(etf|ibit|fbtc|arkb|gbtc|spot bitcoin|inflow|outflow|blackrock)\b", re.I),
    "macro_fed": re.compile(r"\b(fomc|fed|powell|cpi|pce|inflation|rate cut|rate hike|bps|payroll|gdp|tariff)\b", re.I),
    "regulation": re.compile(r"\b(sec|cftc|lawsuit|settlement|approved|approve|reject|ban|executive order|reserve)\b", re.I),
    "whale_flow": re.compile(r"\b(transferred|minted|burned|unknown wallet|whale|coinbase|binance|kraken|bitfinex)\b", re.I),
    "treasury_buy": re.compile(r"\b(acquired|purchased|bought|holdings|strategy|microstrategy|8-k|mstr)\b", re.I),
    "hack_security": re.compile(r"\b(hack|hacked|exploit|breach|drained|stolen|bankrupt|insolvent|freeze)\b", re.I),
}


def resolve_accounts(
    handles: list[str] | None = None,
    include_extended: bool = False,
    config_path: str | None = None,
) -> list[AccountSpec]:
    """Buduje listę kont do monitorowania z argumentów CLI, pliku JSON lub domyślnej listy."""
    if config_path and os.path.exists(config_path):
        with open(config_path, encoding="utf-8") as fh:
            raw = json.load(fh)
        specs: list[AccountSpec] = []
        for item in raw:
            if isinstance(item, str):
                specs.append(get_account_spec(item))
            else:
                specs.append(AccountSpec(**item))
        return specs

    if handles:
        return [get_account_spec(h) for h in handles]

    base = list(CORE_ACCOUNTS)
    if include_extended:
        base.extend(EXTENDED_ACCOUNTS)
    return base


def get_account_spec(handle: str) -> AccountSpec:
    clean = handle.strip().lstrip("@")
    found = ACCOUNTS_BY_HANDLE.get(clean.lower())
    if found:
        return found
    return AccountSpec(handle=clean, layer="custom", role="Konto dodane ręcznie")


def classify_post(text: str, account: str) -> dict[str, object]:
    """Rozpoznaje powiązanie wpisu z BTC/makro oraz przypisuje tagi zdarzeń."""
    spec = get_account_spec(account)
    body = text or ""
    btc_hit = bool(BTC_WORDS.search(body))
    macro_hit = bool(MACRO_WORDS.search(body))
    tags = [name for name, pattern in EVENT_PATTERNS.items() if pattern.search(body)]

    # Konta ściśle krypto są istotne dla BTC zawsze, chyba że wpis to pusty szum;
    # konta makro/polityczne liczą się przy słowach BTC lub kluczowych szokach makro.
    relevant = btc_hit or (spec.always_btc and len(body.strip()) > 0) or (
        spec.layer in {"makro_regulacje", "rynek_news"} and macro_hit
    )

    priority = spec.priority
    if "hack_security" in tags or ("etf" in tags and btc_hit) or ("treasury_buy" in tags and btc_hit):
        priority = "critical"
    elif relevant and spec.priority == "normal":
        priority = "high"

    return {
        "layer": spec.layer,
        "btc_relevant": bool(relevant),
        "macro_relevant": bool(macro_hit),
        "event_tags": tags,
        "priority": priority,
    }
