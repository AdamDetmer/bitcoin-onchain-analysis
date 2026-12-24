"""Zmienne i cele do turnieju modeli prognozujących zmienność BTC.

Wszystkie zmienne są znane na koniec dnia t (UTC); cele dotyczą dni t+1 ... t+h.
Wariancja dzienna v_t = (100 * RV_t)^2, gdzie RV - zmienność zrealizowana z 5-min zwrotów (Binance).

Cel:   y_h(t) = log( średnia v_{t+1..t+h} ),  h = 1, 7, 30      (log-HAR; Corsi, 2009)
       oraz kierunek: 1[zwrot t+1..t+7 > 0] (cel kontrolny)

Grupy zmiennych (do porównań "co dokłada każda grupa"):
    har      - log v z dnia, tygodnia, miesiąca (rdzeń HAR) i dzień tygodnia dnia prognozowanego
    rynek    - zmienność implikowana (DVOL), VIX, zwroty i ich ujemna część (efekt dźwigni), zakres
               dzienny, skoki (RV - bipower), wolumen, S&P 500, dolar, rentowności
    warstwy  - indeksy tłumu, wielorybów i instytucji, miary rozbieżności (notebook 02) i ich
               składowe (z-score'y)
    uwaga    - uwaga i ton mediów/sieci: Wikipedia, Google Trends, Guardian, GDELT, sentyment
               postów i newsów, niepewność (EPU, GPR), publikacja danych makro następnego dnia
    makro    - spread kredytowy Baa (stres na rynku obligacji korporacyjnych; wynik H7, notebook 08)

Zmienne z trendem (uwaga, wolumen) są standaryzowane z-score'em względem poprzednich 365 dni
(rolling_z z src.divergence.index) - bez zaglądania w przyszłość.
Kalendarz zdarzeń krypto (src.events.crypto_events) NIE jest używany: kończy się w 2025 r.
i był budowany ex post.
"""
import numpy as np
import pandas as pd

from src.divergence.index import build_index, layer_components, rolling_z

PANEL = "data/processed/sentiment_panel.parquet"
START = "2018-02-01"            # od kiedy są wszystkie trzy warstwy
HORIZONS = (1, 7, 30)


def _v(panel: pd.DataFrame) -> pd.Series:
    return (100 * panel["rv"]) ** 2


def build(panel: pd.DataFrame | None = None) -> tuple[pd.DataFrame, dict[str, list[str]], pd.DataFrame]:
    """Zwraca (X, grupy -> kolumny, cele). Indeks: data (dni od START)."""
    if panel is None:
        panel = pd.read_parquet(PANEL)
    panel = panel.sort_values("date").reset_index(drop=True)
    p = panel.set_index("date")
    v = _v(p)
    r = 100 * p["log_return"]
    X = pd.DataFrame(index=p.index)

    # --- HAR
    X["har_d"] = np.log(v)
    X["har_w"] = np.log(v.rolling(7, min_periods=5).mean())
    X["har_m"] = np.log(v.rolling(30, min_periods=20).mean())
    # dzień tygodnia dnia prognozowanego (t+1), znany z góry: zmienność BTC ma silny efekt weekendowy
    # (w sobotę log wariancji ok. 1,2 niżej niż w dni robocze) - bez tego prognoza na 1 dzień jest
    # nieuczciwie słaba wobec modeli, które widzą sezonowość w samym szeregu (np. Chronos)
    nxt = (p.index + pd.Timedelta(days=1)).dayofweek
    for k, name in enumerate(["wt", "sr", "czw", "pt", "sob", "nd"], start=1):
        X[f"dow_{name}"] = (nxt == k).astype(float)
    har = ["har_d", "har_w", "har_m"] + [f"dow_{n}" for n in ["wt", "sr", "czw", "pt", "sob", "nd"]]

    # --- rynek
    X["iv_dvol"] = np.log(p["dvol_combined"])
    X["vix"] = p["vix_log"].ffill(limit=4)
    X["ret_d"] = r
    X["ret_w"] = r.rolling(7).sum()
    X["ret_m"] = r.rolling(30).sum()
    X["ret_neg"] = r.clip(upper=0)                                   # efekt dźwigni / asymetria
    X["range"] = np.log(p["range_vol"].where(p["range_vol"] > 0))
    X["jump"] = ((p["rv"] ** 2 - p["rv_bv"] ** 2).clip(lower=0) / p["rv"] ** 2).rolling(7, min_periods=3).mean()
    X["volume_z"] = rolling_z(np.log(p["total_volume"]))
    X["sp500_ret"] = p["sp500_ret"].fillna(0)
    X["dxy_ret"] = p["dxy_ret"].fillna(0)
    X["us10y_chg"] = p["us10y"].ffill(limit=4).diff(5)
    rynek = ["iv_dvol", "vix", "ret_d", "ret_w", "ret_m", "ret_neg", "range", "jump", "volume_z",
             "sp500_ret", "dxy_ret", "us10y_chg"]

    # --- warstwy (indeks rozbieżności i składowe)
    idx = build_index(panel).set_index("date")
    lay = ["tlum", "wieloryby", "instytucje", "div_rozrzut", "div_tlum_wieloryby", "div_tlum_instytucje",
           "div_wieloryby_instytucje"]
    for c in lay:
        X[c] = idx[c]
    comps = layer_components(panel)
    comp_cols = []
    for layer, df in comps.items():
        for c in df.columns:
            name = f"z_{c}"
            X[name] = df[c]
            comp_cols.append(name)
    warstwy = lay + comp_cols

    # --- uwaga, ton, niepewność
    att = {
        "att_wiki": p["wiki_en_bitcoin_log"],
        "att_gtrends": np.log1p(p["gt_bitcoin"]),
        "att_guardian": p["guardian_btc_share"].rolling(7, min_periods=3).mean(),
        "att_gdelt": p["gkg1_attention"].rolling(7, min_periods=3).mean(),
        "tone_gdelt": p["gkg1_tone"].rolling(7, min_periods=3).mean(),
        "att_news_cv": p["cv_btc_share"].rolling(7, min_periods=3).mean(),
        "unc_epu": p["epu_log"].rolling(7, min_periods=3).mean(),
        "unc_gpr": np.log1p(p["gpr_daily"]).rolling(7, min_periods=3).mean(),
    }
    for k, s in att.items():
        X[k] = rolling_z(s)
    X["snt_social"] = p["snt_social"]
    X["snt_news"] = rolling_z(p["snt_cryptovision"].rolling(7, min_periods=3).mean())
    X["macro_release_next"] = p["release_any"].shift(-1).fillna(0)    # kalendarz znany z góry
    uwaga = list(att) + ["snt_social", "snt_news", "macro_release_next"]

    # --- makro: spread kredytowy Baa (Moody's Baa - 10Y), średnia z 7 dni, z-score względem poprzednich
    # 365 dni; jedyna zmienna makro, która w H7 (notebook 08) konsekwentnie poprawiała prognozę zmienności
    X["mk_baa"] = rolling_z(p["baa_spread"].ffill(limit=7).rolling(7, min_periods=3).mean())
    makro = ["mk_baa"]

    # --- cele
    T = pd.DataFrame(index=p.index)
    for h in HORIZONS:
        fut = v[::-1].rolling(h, min_periods=h).mean()[::-1].shift(-1)   # średnia v_{t+1..t+h}
        T[f"y{h}"] = np.log(fut)
    T["dir7"] = (r[::-1].rolling(7, min_periods=7).sum()[::-1].shift(-1) > 0).astype(float)
    T.loc[r[::-1].rolling(7, min_periods=7).sum()[::-1].shift(-1).isna(), "dir7"] = np.nan
    T["ret_next"] = r.shift(-1)

    groups = {"har": har, "rynek": rynek, "warstwy": warstwy, "uwaga": uwaga, "makro": makro}
    X = X.replace([np.inf, -np.inf], np.nan).loc[START:]
    return X, groups, T.loc[START:]
