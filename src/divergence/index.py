"""Indeks rozbieżności tłum - wieloryby - instytucje (hipoteza H4).

Dla każdej z trzech grup uczestników rynku budujemy dzienny indeks nastawienia: średnią
standaryzowanych miar, ustawionych tak, by wartość dodatnia oznaczała optymizm / kupowanie /
pozycje długie, a ujemna - strach / sprzedawanie / zabezpieczanie się.

Bez zaglądania w przyszłość:
- wygładzenie: średnia krocząca z 7 ostatnich dni (dla przepływów - suma 7 dni),
- standaryzacja: z-score względem średniej i odchylenia z poprzednich 365 dni (bez dnia bieżącego),
  min. 120 obserwacji; ucięcie do +-4,
- indeks warstwy = średnia dostępnych z-score'ów (min. 2 miary), więc skład zmienia się w czasie,
  gdy pojawiają się nowe źródła (liczba miar w kolumnie n_<warstwa>),
- szeregi notowane tylko w dni sesji (GBTC, ETF, CFTC) przenosimy na weekendy najwyżej o 4 dni.

Rozbieżność:
- div_tlum_wieloryby  = tłum - wieloryby (tłum optymistyczny, a wieloryby sprzedają),
- div_tlum_instytucje = tłum - instytucje,
- div_wieloryby_instytucje = wieloryby - instytucje,
- div_rozrzut = odchylenie standardowe trzech indeksów (ogólna niezgoda aktorów).

Użycie:
    from src.divergence.index import build_index
    idx = build_index(panel)        # panel z data/processed/sentiment_panel.parquet
"""
import numpy as np
import pandas as pd

WINDOW = 365
MIN_OBS = 120
SMOOTH = 7
CLIP = 4.0
ETF_DATE = pd.Timestamp("2024-01-11")

# (kolumna panelu, znak, przekształcenie, opis)
# przekształcenia: level - poziom, log - logarytm, sum7 - suma 7 dni, pre_etf - poziom tylko przed ETF
LAYERS = {
    "tlum": [
        ("fng_value", +1, "level", "Fear & Greed (alternative.me)"),
        ("all_acc_ls", +1, "log", "Binance: long/short wszystkich kont"),
        ("margin_long_share", +1, "level", "Bitfinex: udział longów w pozycjach lewarowanych"),
        ("funding_8h_mean", +1, "level", "Deribit: funding kontraktu perpetual"),
        ("binance_funding_8h", +1, "level", "Binance: funding kontraktu perpetual"),
        ("kimchi_premium_pct", +1, "level", "Kimchi premium (Korea vs świat)"),
        ("snt_social", +1, "level", "Sentyment postów: tweety, Reddit, Bluesky (Twitter-RoBERTa)"),
    ],
    "wieloryby": [
        ("ex_netflow_btc", -1, "sum7", "Saldo przepływów na giełdy (napływ = zamiar sprzedaży)"),
        ("cdd", -1, "log", "Coin Days Destroyed (budzenie się starych monet)"),
        ("lth_spent_share", -1, "level", "Udział monet starszych niż 155 dni w wydanych"),
        ("top_pos_ls", +1, "log", "Binance: long/short największych traderów (pozycje)"),
    ],
    "instytucje": [
        ("coinbase_premium_pct", +1, "level", "Premia Coinbase (cena w USD vs świat, głównie kurs USDT)"),
        ("cot_assetmgr_net_pct", +1, "level", "CME: pozycja netto zarządzających aktywami"),
        ("gbtc_premium_pct", +1, "pre_etf", "Premia GBTC (do konwersji na ETF)"),
        ("etf_flow_total_musd", +1, "sum7", "Przepływy netto do spotowych ETF-ów"),
        ("skew_25d", -1, "level", "Opcje: skośność 25 delta (drogie puty = strach)"),
        ("pc_ratio_log", -1, "level", "Opcje: put/call (wolumen)"),
    ],
}
SESSION_ONLY = {"gbtc_premium_pct", "etf_flow_total_musd", "cot_assetmgr_net_pct"}
# wariant o stałym składzie (test odporności): tylko miary dostępne przez >= 94% dni od 02.2018 -
# bez sentymentu postów (luki), fundingów i long/short z Binance (od 2019-2021), premii GBTC (do ETF-ów)
# i przepływów do ETF-ów (od 2024 r.)
FIXED = {
    "tlum": ["fng_value", "margin_long_share", "kimchi_premium_pct"],
    "wieloryby": ["ex_netflow_btc", "cdd", "lth_spent_share"],
    "instytucje": ["coinbase_premium_pct", "cot_assetmgr_net_pct", "skew_25d", "pc_ratio_log"],
}


def _transform(s: pd.Series, how: str, dates: pd.Series) -> pd.Series:
    if how == "log":
        return np.log(s.where(s > 0)).rolling(SMOOTH, min_periods=3).mean()
    if how == "sum7":
        return s.fillna(0).rolling(SMOOTH, min_periods=3).sum().where(s.notna().rolling(SMOOTH).max() > 0)
    if how == "pre_etf":
        s = s.where(dates.values < ETF_DATE)
    return s.rolling(SMOOTH, min_periods=3).mean()


def rolling_z(s: pd.Series) -> pd.Series:
    """z-score względem poprzednich WINDOW dni (bez bieżącego) - bez zaglądania w przyszłość."""
    past = s.shift(1).rolling(WINDOW, min_periods=MIN_OBS)
    return ((s - past.mean()) / past.std()).clip(-CLIP, CLIP)


def layer_components(panel: pd.DataFrame) -> dict[str, pd.DataFrame]:
    panel = panel.sort_values("date").reset_index(drop=True)
    out = {}
    for layer, items in LAYERS.items():
        cols = {}
        for col, sign, how, _ in items:
            if col not in panel:
                continue
            s = panel[col].astype(float)
            if col in SESSION_ONLY:
                s = s.ffill(limit=4)
            cols[col] = sign * rolling_z(_transform(s, how, panel["date"]))
        out[layer] = pd.DataFrame(cols).set_index(panel["date"])
    return out


def build_index(panel: pd.DataFrame, min_vars: int = 2, fixed: bool = False) -> pd.DataFrame:
    """fixed=True: indeks o stałym składzie (FIXED) - do testu, czy wyniki nie wynikają z dochodzenia źródeł."""
    comps = layer_components(panel)
    if fixed:
        comps = {k: v[[c for c in FIXED[k] if c in v]] for k, v in comps.items()}
    idx = pd.DataFrame(index=comps["tlum"].index)
    for layer, z in comps.items():
        n = z.notna().sum(axis=1)
        idx[layer] = z.mean(axis=1).where(n >= min_vars)
        idx[f"n_{layer}"] = n
    idx["div_tlum_wieloryby"] = idx["tlum"] - idx["wieloryby"]
    idx["div_tlum_instytucje"] = idx["tlum"] - idx["instytucje"]
    idx["div_wieloryby_instytucje"] = idx["wieloryby"] - idx["instytucje"]
    idx["div_rozrzut"] = idx[["tlum", "wieloryby", "instytucje"]].std(axis=1, ddof=0).where(
        idx[["tlum", "wieloryby", "instytucje"]].notna().all(axis=1))
    return idx.reset_index()


def future_targets(panel: pd.DataFrame, horizon: int = 30) -> pd.DataFrame:
    """Zmienne objaśniane z PRZYSZŁOŚCI (t+1 ... t+h): zmienność, zwrot, maks. obsunięcie."""
    p = panel.sort_values("date").set_index("date")
    r = p["log_return"]
    rv = p["rv"] if "rv" in p else r.abs()
    out = pd.DataFrame(index=p.index)
    # średnia zmienność zrealizowana w kolejnych h dniach (log); pojedyncze dni bez danych 5-minutowych
    # (przerwy techniczne Binance, 5-8 dni w roku do 2021 r.) pomijamy - wymóg 80% dni okna, zamiast
    # tracić przez każdy brak całe okno (ok. 500 dni w latach 2018-2021)
    out[f"rv_fwd{horizon}"] = np.log(rv.shift(-horizon).rolling(horizon, min_periods=max(1, int(0.8 * horizon))).mean())
    out[f"ret_fwd{horizon}"] = r.shift(-horizon).rolling(horizon, min_periods=horizon).sum()
    # maksymalne obsunięcie od dzisiejszego zamknięcia w kolejnych h dniach
    price = p["price"]
    future_min = price[::-1].rolling(horizon, min_periods=horizon).min()[::-1].shift(-1)
    out[f"mdd_fwd{horizon}"] = np.log(future_min / price).clip(upper=0)
    # kontrole: bieżąca zmienność (HAR: dzień, tydzień, miesiąc) i zwrot z ostatnich 30 dni
    out["rv_d"] = np.log(rv)
    out["rv_w"] = np.log(rv.rolling(7, min_periods=5).mean())
    out["rv_m"] = np.log(rv.rolling(30, min_periods=24).mean())
    out["ret_past30"] = r.rolling(30).sum()
    return out.reset_index()
