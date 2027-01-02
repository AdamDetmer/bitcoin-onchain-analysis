"""Rejestr wszystkich testów w pracy i poprawka na całość (pomysł IV-20).

Poziom 1, testy główne: jeden test na każde pytanie badawcze (hipotezy H1-H8 i każdy sprawdzony pomysł), wpisane ręcznie w PRIMARY razem
z miejscem, z którego skrypt sam czyta wartość p. Wpisane są także wyniki negatywne.
REJESTR ZAMKNIĘTY 1.01.2027 na 97 testach (decyzja autora). Nowe pomysły trafiają do thesis/raport/dalsze_badania.md, a nie tutaj. Wartości p
nadal przeliczają się z danymi, ale zmiana listy pytań zatrzymuje skrypt. Testy na żywo mają własne prerejestracje i nie wchodzą do rejestru.
Poziom 2, wszystkie wartości p zapisane w plikach wyników (JSON i CSV w data/processed), łącznie z pomocniczymi i podokresami.
Na obu poziomach: korekta Benjaminiego-Hochberga (FDR 5%); na poziomie 1 także Benjaminiego-Yekutielego, ważna przy dowolnej zależności
testów (wiele testów H8 używa tych samych dni). Informacyjnie próg |t| > 3 (Harvey, Liu i Zhu, 2016) = p dwustronne < 0,0027.

Czego rejestr nie robi: testy pomocnicze są silnie zależne (te same dni, zagnieżdżone podokresy), więc poziom 2 opisuje skalę szukania, a nie
liczbę niezależnych prób. Testy kalibracji (Kupiec), MCS i wartości już poprawione (Holm, Romano-Wolf) są pominięte.

Uruchomienie z katalogu głównego repo, po każdym nowym wyniku:
    python -m src.summary.test_registry
Wynik: thesis/raport/rejestr_testow.csv (poziom 1), rejestr_testow_wszystkie.csv (poziom 2)
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import re

import numpy as np
import pandas as pd
from scipy.stats import norm

ROOT, OUT = os.path.join("data", "processed"), os.path.join("thesis", "raport")
J = lambda f: json.load(open(os.path.join(ROOT, f), encoding="utf-8"))
C = lambda f: pd.read_csv(os.path.join(ROOT, f))
two = lambda t: float(2 * norm.sf(abs(t)))


def rec(f: str, key: str | None = "tests", p: str = "p_jednostronne", **where):
    """Pierwszy rekord listy `key` w pliku JSON spełniający warunki."""
    def get():
        d = J(f) if key is None else J(f)[key]
        r = next(x for x in d if all(x.get(k) == v for k, v in where.items()))
        eff = r.get("zmiana_pct", r.get("roznica_pct_rocznie", r.get("roznica", r.get("beta"))))
        return r[p], eff
    return get


def csv(f: str, p: str, eff: str | None = None, **where):
    def get():
        d = C(f)
        for k, v in where.items():
            d = d[d[k] == v]
        r = d.iloc[0]
        return float(r[p]), (float(r[eff]) if eff else None)
    return get


def h1():
    r = C("textinfo/tone_pred.csv").query("zmienna == 'posty (tweety, Reddit, Bluesky)' and cel == 'zwrot 7 d.'").iloc[0]
    return two(r["t"]), float(r["beta"])


def h4():
    r = next(x for x in J("risk/stronger_base.json")["h4"] if x["okres"] == "od 2018" and x["zmienne"] == "div_rozrzut")
    return two(r["t"]), r["beta"]


def placebo():
    P = pd.read_parquet(os.path.join(ROOT, "risk", "placebo.parquet"))
    r = float(P.loc[P["shift"] == 0, "ogon_po"].iloc[0])
    return (1 + int((P.loc[P["shift"] != 0, "ogon_po"] <= r).sum())) / len(P), r


def harplus():
    """Wariant wybrany po obejrzeniu wyników, więc p po poprawce Šidáka na 8 porównanych modeli z nastrojami: H8, H8 (L1), trzy H8 + mikro,
    HAR+_H8, HAR+_H8_L1 i HAR+_H8_L1_FZ0 (orderflow_risk, orderflow_robustness, harplus_l1_validation). Surowe p jest w poziomie 2."""
    p, eff = rec("risk/harplus_l1_validation.json", test="HAR+_H8_L1_FZ0 vs REF", okres="2021–2026")()
    return 1 - (1 - p) ** 8, eff


def ccm():
    """Najsilniejszy z 15 związków od nastrojów do zmienności, p po korekcie Holma na wszystkie 30 testów CCM."""
    r = min((x for x in J("divergence/ccm_test.json")["results"] if x["kierunek"] == "warstwa -> vol"), key=lambda x: (x["p_holm"], x["p_surr"]))
    return r["p_holm"], r["rho_Lmax"]


ETF, G = {"okres": "po ETF"}, {"okres": "po ETF", "test": "główny"}
# (hipoteza, pytanie, strony testu, funkcja)
PRIMARY = [
    ("H1", "Ton postów przewiduje zwrot w 7 dni", 2, h1),
    ("H2", "Nastrój tłumu zmienia prawdopodobieństwo przejścia reżimu", 2, csv("regimes/tvtp_tests.csv", "p", model="dzienne MS(2)-GARCH-t", zmienna="tlum")),
    ("H3", "Publikacja CPI zwiększa zmienność (vs placebo)", 2, lambda: (next(x for x in J("events/h3_metrics.json")["macro_summary"] if x["type"] == "CPI")["p_vs_placebo"], None)),
    ("H3", "Płytszy rynek przed publikacją wzmacnia reakcję", 2, lambda: (lambda r: (r["p_dwustronne"], r["beta"]))(J("events/liquidity.json")["glowny"])),
    ("H3", "Jastrzębie dane obniżają cenę w 15 minut", 2, lambda: (lambda r: (r["p_hawk"], r["b_hawk"]))(J("events/h3_asymmetry.json")["regressions"]["dir_ret_15m"])),
    ("H3", "CPI wyższe od oczekiwań rynku Kalshi obniża cenę w 15 minut", 2, lambda: (lambda r: (r["p_dwustronne"], r["beta"]))(J("events/kalshi_test.json")["tests"][0])),
    ("H4", "Niezgoda grup wyprzedza zmienność w 30 dni", 2, h4),
    ("H5", "Niezgoda grup zmienia przejścia reżimów", 2, lambda: (J("regimes/h5_calibration.json")["p"], J("regimes/h5_calibration.json")["LR"])),      # p po kalibracji, nie z chi-kwadrat
    ("H6", "Związek grup z ryzykiem zmienił się po ETF-ach (30 dni)", 2, lambda: (J("etf/info.json")["h30"]["p_grupy"], None)),
    ("H6", "Przepływ informacji instytucje -> tłum wzrósł po ETF-ach", 1, lambda: (lambda r: (r["p_wzrost"], r["zmiana_mbit"]))(J("etf_transfer_entropy.json")["zmiana"][0])),
    ("H7", "Niepewność (VIX) zmienia przejścia reżimów", 2, csv("macro/tvtp_uncertainty.csv", "p", zmienna="VIX", kontrole="brak")),
    ("H7", "Makro poprawia prognozę zmienności (1 dzień)", 2, csv("macro/h8_macro.csv", "p DM", "zmiana QLIKE (%)", h=1, scenariusz="B", wariant="z makro")),
    ("H8", "Nastroje i niezgoda poprawiają VaR/ES po ETF-ach (test główny)", 1, rec("risk/anatomy.json", "variants", wariant="pełny model", **ETF)),
    ("H8", "Placebo: przesunięte nastroje dają tyle samo", 1, placebo),
    ("H8", "Wszystkie 2592 warianty naraz (mediana)", 1, lambda: (J("risk/spec_curve.json")["p"]["mediana"], J("risk/spec_curve.json")["wynik"]["mediana"])),
    ("H8", "Nastroje w modelach z literatury", 1, rec("risk/literature.json", model="Średnia czterech + nastroje", **ETF)),
    ("H8", "Rada ekspertów z tłumem", 2, rec("risk/council.json", p="p", model="Rada z tłumem", odniesienie="Rada z kopiami", okres="2021–2026")),
    ("H8", "Nastroje ponad rynek w samym ogonie", 1, rec("risk/tail_control.json", model="ogon: rynek + nastroje", odniesienie="ogon: rynek", **ETF)),
    ("H8", "Powtórzenie na Ethereum", 1, rec("risk/eth_replication.json", model="ETH", test="główny")),
    ("H8", "Pozycje traderów z ETH i COIN-M vs bez pozycji", 1, lambda: positioning_eth()),
    ("H8", "Nastroje ponad rynek opcji", 1, rec("risk/option_tail.json", **G)),
    ("H8", "Więcej miar z opcji (premia, struktura, butterfly)", 1, rec("risk/option_parts.json", **G)),
    ("H8", "Silniejszy model bazowy", 1, rec("risk/stronger_base.json", okres="po ETF", test="A główny")),
    ("H8", "Niezgoda wewnątrz tłumu", 1, rec("risk/stronger_base.json", okres="po ETF", test="B główny")),
    ("H8", "Horyzonty 1, 7 i 30 dni razem", 1, rec("risk/multi_horizon.json", p="p_aSPA", okres="po ETF", blok=30)),
    ("H8", "GARCH-MIDAS z nastrojami", 1, rec("risk/garch_midas.json", **G)),
    ("H8", "Samokorygujący się VaR (conformal)", 1, rec("risk/conformal.json", **G)),
    ("H8", "Test fluktuacji (stabilność w czasie)", 1, lambda: (J("risk/eval_tools.json")["fluktuacje"]["p"], None)),
    ("H8", "Nastroje w modelach foundation", 1, rec("risk/foundation_var.json", **G)),
    ("H8", "Napięcie: nietypowy układ grup", 1, rec("regimes/tension.json", **G)),
    ("H8", "Ogon tylko z wieku monet i opcji", 1, rec("risk/option_parts.json", model="CDD + stare", **ETF)),
    ("H8", "Bez dni przetasowań monet na giełdach", 1, rec("risk/cdd_clean.json", wariant="bez znanych", **ETF)),
    ("H8", "Premia Coinbase bez kursu USDT", 1, rec("risk/premium_parts.json", wariant="bez USDT", **ETF)),
    ("H8", "H8 vs EVT-GARCH", 1, rec("risk/stress_models.json", test="główny EVT")),
    ("H8", "H8 z bezpiecznikiem w stresie vs HAR + rynek, 2021-2026", 1, rec("risk/stress_models.json", test="główny bezpiecznik")),
    ("H8", "Kombinacja H8 i HAR + rynek z uczeniem wag, 2021-2026", 1, rec("risk/stress_models.json", test="główny kombinacja")),
    ("H8", "H8 szkodzi w stresie (losowanie epizodów)", 2, lambda: (lambda r: (r["p_dwustronne"], r["zmiana_pkt"]))(J("risk/stress_models.json")["epizody"])),
    ("H8", "Przewaga H8 inna w dni robocze niż w weekend", 2, lambda: (lambda r: (r["p_dwustronne"], r["w_grupie_pct"] - r["poza_pct"]))(J("risk/robust_checks.json")["weekend"])),
    ("H8", "Więcej przekroczeń VaR w dni wygasania opcji", 2, lambda: (J("risk/robust_checks.json")["wygasanie"]["miesięczne"]["HAR + rynek"]["p_dwustronne"], None)),
    ("H8", "Pozycje największych traderów z OKX w miejsce Binance", 1, rec("risk/positioning_okx.json", test="główny H8")),
    ("H4", "Niezgoda z pozycjami z OKX wyprzedza zmienność", 2, lambda: (lambda r: (two(r["t"]), r["beta"]))(next(x for x in J("risk/positioning_okx.json")["h4"] if x["test"]))),
    ("H8", "Nastroje pomagają także przy ryzyku wzrostów (prawy ogon)", 1, rec("risk/model_variants.json", czesc="prawy", test="główny")),
    ("H8", "VaR i ES uczone razem, z wygaszaniem w stresie, 2021-2026", 1, rec("risk/model_variants.json", czesc="laczny", test="główny")),
    ("H8", "Kurs USDT jako osobny czynnik", 1, rec("risk/model_variants.json", czesc="stablecoiny", test="główny")),
    ("H8", "H8 bez kalibracji DVOL na późniejszych danych", 1, rec("risk/model_variants.json", czesc="dvol", test="główny")),
    ("H8", "H8 na cenach z Binance", 1, rec("risk/price_source.json", test="główny")),
    ("H8", "H8 z prawdziwymi datami publikacji danych", 1, rec("risk/publication_lags.json", test="główny")),
    ("H8", "H8 w oknach 8-godzinnych", 1, rec("risk/intraday_windows.json", test="główny")),
    ("H8", "H8 w dobie nowojorskiej (koniec o 16:00)", 1, rec("risk/measure_checks.json", wariant="Nowy Jork 16:00", **ETF)),
    ("H8", "H8 średnio dla 12 godzin końca doby", 1, lambda: (lambda r: (r["p_jednostronne"], r["zmiana_pct"]))(J("risk/day_end_hours.json")["laczny"])),
    ("H8", "H8 lepsza w całym lewym ogonie (ogon-CRPS)", 1, lambda: (lambda r: (r["p_jednostronne"], r["zmiana"]))(next(x for x in J("risk/tail_shape.json")["tests"] if x["pomysl"] == "IV-16" and x["test"] == "główny"))),
    ("H8", "Samowzbudzające się straty (Hawkes-POT) vs HAR + rynek", 1, lambda: (lambda r: (r["p_jednostronne"], r["zmiana"]))(next(x for x in J("risk/tail_shape.json")["tests"] if x["pomysl"] == "IV-12" and x["test"] == "główny"))),
    ("H8", "Ogon z monet starszych niż 2 lata", 1, rec("risk/cdd_bands.json", wariant="2+ lata", **ETF)),
    ("H8", "Ujemna gamma wyznacza dni przegranej H8", 2, lambda: (lambda r: (r["p"], r["beta"]))(J("risk/gamma_exposure.json")["regresje"]["glowny_dni_ujemnej_gammy"]["ujemna"])),
    ("H8", "H8 + spread Corwina-Schultza", 1, rec("risk/new_measures.json", wariant="H8 + spread Corwina-Schultza")),
    ("H8", "H8 + spread Abdiego-Ranaldo", 1, rec("risk/new_measures.json", wariant="H8 + spread Abdiego-Ranaldo")),
    ("H8", "H8 + Amihud", 1, rec("risk/new_measures.json", wariant="H8 + Amihud")),
    ("H8", "H8 + bazis CME", 1, rec("risk/new_measures.json", wariant="H8 + bazis CME")),
    ("H8", "H8 + płynność netto Fed", 1, rec("risk/new_measures.json", wariant="H8 + płynność netto Fed")),
    ("H8", "H8 + premia ETF-ów", 1, rec("risk/new_measures.json", wariant="H8 + premia ETF-ów")),
    ("H8", "Ton Reddita ważony zaangażowaniem", 1, rec("risk/engagement.json", wariant="H8, ton ważony")),
    ("H8", "Napływ nowicjuszy na Reddicie", 1, rec("risk/engagement.json", wariant="H8 + nowicjusze")),
    ("H8", "H8 + obrót na Solanie (memecoiny)", 1, rec("risk/memecoins.json", wariant="H8 + Solana")),
    ("H8", "H8 + dźwignia (otwarte pozycje do rezerw giełd)", 1, rec("risk/leverage.json", wariant="H8 + dźwignia")),
    ("H8", "H8 + otwarte pozycje do obrotu", 1, rec("risk/leverage.json", wariant="H8 + pozycje do obrotu")),
    ("H8", "H8 + koszt dźwigni (funding ponad SOFR)", 1, rec("risk/leverage.json", wariant="H8 + koszt dźwigni")),
    ("H5", "Dźwignia steruje przejściami reżimów", 2, lambda: (J("risk/leverage.json")["h5"]["p"], J("risk/leverage.json")["h5"]["LR"])),
    ("H8", "Ceny opcji poprawione o CDD i premię Coinbase", 1, rec("risk/entropy_pooling.json", test="główny", okres="po ETF")),
    ("H8", "Alarm H8 dla zakupu opcji put", 1, rec("risk/put_hedge.json", test="główny")),
    ("H8", "Nastroje z Bitcoina a ryzyko Solany", 1, rec("risk/sol_replication.json", test="główny A")),
    ("H8", "H8 na Solanie z własnymi nastrojami", 1, rec("risk/sol_replication.json", test="główny B")),
    ("Kierunek", "Model godzinowy zarabia po usunięciu błędów oceny", 1, lambda: (lambda r: (r["p_jednostronne"], r["sredni_zwrot_pct"]))(J("risk/leakage_ablation.json")["test_glowny"])),
    ("H3", "Treść wiadomości (LLM) zapowiada zwrot w 15 minut", 1, lambda: (lambda r: (r["p_jednostronne"], r["beta_pct"]))(next(x for x in J("events/llm_direction.json")["tests"] if x["test"] == "główny"))),
    ("Tekst", "Przeciek w LLM: modele o różnych datach wiedzy", 1, lambda: (lambda r: (r["p_jednostronne"], r["b"]))(next(x for x in J("llm/cutoffs.json")["tests"] if x["test"] == "główny"))),
    ("H2", "Udział $BTC we wzmiankach na X zapowiada zmienność (7 dni)", 2, lambda: (lambda r: (r["p"], r["beta"]))(next(x for x in J("textinfo/x_attention.json")["zmiennosc"] if x["test"]))),
    ("H2", "Wikipedia wyprzedza wzmianki na X", 2, lambda: (lambda r: (r["p"], r["suma_wsp"]))(next(x for x in J("textinfo/x_attention.json")["kolejnosc"] if x.get("test")))),
    ("Tekst", "Memecoiny odciągają tłum od Bitcoina", 1, lambda: (lambda r: (r["p_jednostronne_ujemna"], r["korelacja"]))(next(x for x in J("risk/memecoins.json")["korelacje"] if x["memecoiny"] == "solana" and x["z"] == "posty"))),
    ("Tekst", "Zmienność odczytana z tekstów sprzed 2021 r. (na wzór NVIX)", 2, rec("nlp/text_iv.json", p="p_dwustronne", test="główny")),
    ("H6", "Bazis CME zapowiada napływy do ETF-ów", 2, lambda: (lambda r: (r["p_dwustronne"], r["beta"]))(J("risk/new_measures.json")["naplywy"]["wspolczynniki"][0])),
    ("H5", "Niezgoda skraca spokój w modelu skoków", 1, lambda: (lambda r: (r["p_jednostronne"], r["beta"]))(next(x for x in J("regimes/side_checks.json")["skoki"] if x["lambda"] == 30 and x["okres"] == "2018–2026"))),
    ("H2", "Ton postów zapowiada punkt zmiany zmienności", 2, lambda: (lambda r: (r["p_dwustronne"], r["beta"]))(J("regimes/side_checks.json")["punkty_zmiany"]["testy"][0])),
    ("H2", "Ton mediów zapowiada punkt zmiany zmienności", 2, lambda: (lambda r: (r["p_dwustronne"], r["beta"]))(J("regimes/side_checks.json")["punkty_zmiany"]["testy"][1])),
    ("Zmienność", "TimesFM 3.0 vs HAR + rynek + warstwy (1 dzień)", 2, rec("forecast/timesfm_tests.json", None, "p", h=1, odniesienie="HAR + rynek + warstwy")),
    ("Tekst", "Przeciek przyszłości w modelu językowym (ChronoBERT)", 1, rec("llm/chronobert.json", p="p_przeciek", cel="zwrot t+1", lata="2020-2023")),
    ("Tekst", "Tematy narracji przewidują zmienność", 1, rec("nlp/narratives.json", h=7, okres="2021–2025")),
    ("H8", "Strach i przekonanie o krachu z LLM zamiast nastrojów", 1, rec("llm/emotions.json", wariant="strach + krach", okres="po ETF")),
    ("Tekst", "Wektory postów przewidują zmienność (7 dni)", 1, rec("nlp/post_vectors.json", test="główny")),
    ("Tekst", "Udział postów pisanych przez AI od 2024 r. ponad 1%", 1, lambda: (lambda r: (r["p_ponad_1pct"], r["udzial_pct"]))(next(x for x in J("nlp/ai_share.json")["udzialy"] if x.get("test")))),
    ("H1", "Ton Farcastera zapowiada zwrot w 7 dni", 2, rec("textinfo/farcaster.json", p="p", test="główny H1")),
    ("H2", "Liczba wpisów na Farcasterze zapowiada zmienność (7 dni)", 2, rec("textinfo/farcaster.json", p="p", test="główny H2")),
    ("Kierunek", "Polymarket vs model (Brier)", 2, rec("risk/polymarket.json", p="p", test="główny")),
    ("Kierunek", "Drugi model oceniający sygnał trendu", 1, rec("risk/meta_label.json", test="główny")),
    ("Zmienność", "Cechy przepływu zleceń poprawiają prognozę zmienności", 2, rec("risk/orderflow_risk.json", p="p_dwustronne", test="A główny: mikro vs REF", miara="QLIKE", **ETF)),
    ("H8", "H8 z karą L1 w ogonie vs zwykła H8", 1, rec("risk/orderflow_risk.json", test="B główny: H8 (ogon L1) vs H8", **ETF)),
    ("H8", "H8 na mocniejszej bazie, z karą L1 (wybrana z 8 wariantów), 2021-2026", 1, harplus),
    ("H6", "Nastroje lub niezgoda wpływają na zmienność (CCM)", 1, ccm),
    ("H8", "H8 + cztery sygnały naraz (rozjazd fundingu, górnicy, opłaty, cisza)", 1, rec("risk/small_signals.json", test="główny")),
]


CLOSED_ON, CLOSED_N, CLOSED_HASH = "2027-01-01", 97, "933eebec961c7dfc"


def check_closed(primary=None) -> None:
    """Zatrzymuje skrypt, gdy po zamknięciu rejestru ktoś dodał, usunął albo przeredagował pytanie."""
    primary = PRIMARY if primary is None else primary
    h = hashlib.sha256("\n".join(f"{h}|{q}|{s}" for h, q, s, _ in primary).encode()).hexdigest()[:16]
    if len(primary) != CLOSED_N or h != CLOSED_HASH:
        raise ValueError(f"Rejestr testów zamknięto {CLOSED_ON} na {CLOSED_N} pytaniach, a lista się zmieniła ({len(primary)}). Nowe pomysły: thesis/raport/dalsze_badania.md")


def positioning_eth():
    r = next(x for x in J("risk/positioning.json")["vs_bez"] if "główny" in x["wariant"])
    return r["p_jednostronne"], r["zmiana_pct_vs_bez"]


def bh(p: pd.Series) -> pd.Series:
    """Wartości q Benjaminiego-Hochberga."""
    o = p.sort_values(ascending=False)
    n = len(o)
    return pd.Series(np.minimum.accumulate(o.to_numpy() * n / np.arange(n, 0, -1)), index=o.index).clip(upper=1).reindex(p.index)


SKIP = re.compile(r"kupiec|mcs|holm|_rw|p_raw|raw|pct|fixed_b|uSPA|p_uczciwy|p_z_przyszlosci|p_h\d|p_spokoj|pokrycie|kryt|p_equal|p10|p90|p_sup_", re.I)
ISP = re.compile(r"^p($|[_ ])|_p$", re.I)


def harvest() -> pd.DataFrame:
    rows = []

    def walk(o, f, path, label):
        if isinstance(o, dict):
            lab = " | ".join(str(v) for k, v in o.items() if isinstance(v, str))[:160] or label
            both = "p_jednostronne" in o
            for k, v in o.items():
                if isinstance(v, (dict, list)):
                    walk(v, f, f"{path}/{k}", lab)
                elif isinstance(v, (int, float)) and not isinstance(v, bool) and ISP.search(k) and not SKIP.search(k) and not (both and k == "p_dwustronne") and 0 <= v <= 1:
                    rows.append({"plik": f, "miejsce": f"{path}/{k}", "opis": lab, "p": float(v)})
        elif isinstance(o, list):
            for i, v in enumerate(o):
                walk(v, f, f"{path}[{i}]", label)
    for f in sorted(glob.glob(os.path.join(ROOT, "**", "*.json"), recursive=True)):
        if "_old" not in f and "independent_" not in f:            # powtórzenie tym samym testem to nie nowy test
            walk(json.load(open(f, encoding="utf-8")), os.path.relpath(f, ROOT).replace("\\", "/"), "", "")
    for f in sorted(glob.glob(os.path.join(ROOT, "**", "*.csv"), recursive=True)):
        rel = os.path.relpath(f, ROOT).replace("\\", "/")
        if rel.count("/") == 0 or "params" in rel or "z_botami" in rel or "coef" in rel:
            continue
        d = pd.read_csv(f)
        for c in [c for c in d if ISP.search(str(c)) and not SKIP.search(str(c)) and pd.api.types.is_numeric_dtype(d[c])]:
            txt = d.select_dtypes(exclude="number").astype(str).agg(" | ".join, axis=1) if len(d.select_dtypes(exclude="number").columns) else pd.Series("", index=d.index)
            ok = d[c].between(0, 1)
            rows += [{"plik": rel, "miejsce": f"{c}[{i}]", "opis": txt[i][:160], "p": float(d.at[i, c])} for i in d.index[ok]]
    return pd.DataFrame(rows)


def build_primary_registry() -> pd.DataFrame:
    """Recalculate all primary tests from current processed results."""
    check_closed()
    rows = []
    for h, q, sides, get in PRIMARY:
        p, eff = get()
        rows.append({"hipoteza": h, "pytanie": q, "strony": sides, "efekt": eff, "p": float(p)})
    P = pd.DataFrame(rows)
    P["q_BH"] = bh(P["p"])
    P["q_BY"] = (P["q_BH"] * (1 / np.arange(1, len(P) + 1)).sum()).clip(upper=1)      # Benjamini-Yekutieli: ważna przy dowolnej zależności testów
    P["istotne_5pct"], P["po_BH"], P["po_BY"] = P["p"] < 0.05, P["q_BH"] < 0.05, P["q_BY"] < 0.05
    P["t_ponad_3"] = np.where(P["strony"] == 2, P["p"], 2 * np.minimum(P["p"], 0.5)) < 0.0027
    return P


def main() -> None:
    P = build_primary_registry()
    A = harvest()
    A["q_BH"] = bh(A["p"])
    os.makedirs(OUT, exist_ok=True)
    P.round(5).to_csv(os.path.join(OUT, "rejestr_testow.csv"), index=False, encoding="utf-8")
    A.round(6).to_csv(os.path.join(OUT, "rejestr_testow_wszystkie.csv"), index=False, encoding="utf-8")
    pd.set_option("display.width", 220)
    pd.set_option("display.max_colwidth", 70)
    print(P.sort_values("p").round(4).to_string(index=False))
    print(f"\nTesty główne: {len(P)}; p < 0,05: {P['istotne_5pct'].sum()}; po poprawce BH: {P['po_BH'].sum()}; po ostrzejszej BY: {P['po_BY'].sum()} ({', '.join(P.loc[P['po_BY'], 'pytanie'])}); |t| > 3: {P['t_ponad_3'].sum()}")
    print(f"Wszystkie wartości p: {len(A)}; p < 0,05: {(A['p'] < .05).sum()} ({(A['p'] < .05).mean():.0%}); po poprawce BH: {(A['q_BH'] < .05).sum()}")
    print(A.groupby("plik")["p"].agg(["size", lambda x: int((x < .05).sum())]).to_string())


if __name__ == "__main__":
    main()
