"""Ręczne etykiety postów: który model sentymentu lepiej czyta NASZE korpusy.

Fear & Greed (src.sentiment.distill) mierzy rynek, a nie treść wpisów. Tu rozstrzyga człowiek: 500 postów z Reddita
i Bluesky (te korpusy tworzą po 2022 r. warstwę tłumu) od 05.2024, czyli po dacie wiedzy LLM i po okresie nauki ucznia.

Losowanie: po 250 postów z korpusu, w tym 150, w których LLM i Twitter-RoBERTa dają różne etykiety, i 100 zgodnych
(na niezgodnych widać różnicę między modelami). Wagi = odwrotność szansy wylosowania, więc wyniki dotyczą całego
korpusu, a nie samych trudnych przypadków. Tylko posty po angielsku (prosta reguła słów), bez powtórzeń.
40 postów pojawia się drugi raz pod koniec arkusza: mierzą zgodność oceniającego z samym sobą.
Arkusz nie pokazuje źródła, daty ani ocen modeli. Klucz: data/processed/nlp/human_labels_key.parquet - nie zaglądać
przed skończeniem etykiet.

USTALONE PRZED ETYKIETOWANIEM (22.12.2026):
  - miara główna: ważona korelacja wyniku modelu (P(poz) - P(neg)) z etykietą (-1, 0, 1), oba korpusy po połowie,
    bo do indeksu tłumu wchodzi średni wynik, a nie klasa; etykiety "0 = nie da się ocenić" pomijamy;
  - uczeń (własny model) zastępuje Twitter-RoBERTa tylko, gdy dolny koniec 95% przedziału różnicy korelacji
    (bootstrap w warstwach) jest powyżej 0; wtedy przeliczamy H1 i H8. W innym wypadku zostaje Twitter-RoBERTa;
  - wynik ważny tylko przy co najmniej 400 ocenionych postach i kappa z powtórek (wagi kwadratowe) co najmniej 0,6;
  - pomocniczo: AUC spadek/wzrost, osobno korpusy, LLM i poprzedni własny model.
Ograniczenie: pytanie w arkuszu (czego autor spodziewa się po cenie) jest takie samo jak w instrukcji dla LLM,
więc sprzyja uczniowi względem modelu tonu; ale właśnie to nastawienie ma mierzyć warstwa tłumu. Jeden oceniający.

ZMIANA PRZED OCENĄ WYNIKÓW (25.12.2026): aplikacja pokazuje pod postem tłumaczenie na polski, na prośbę oceniającego. Tłumaczył Claude, a nie
żaden z ocenianych modeli (przekład Qwena mógłby przechylić etykiety na jego korzyść), bez wglądu w ich wyniki. O etykiecie decyduje oryginał;
tłumaczenie można ukryć. Powtórzone posty mają to samo tłumaczenie. Próba, miary i progi bez zmian.

Tego samego dnia: zestaw także w 18 częściach po 30 postów, do oceny po kolei. Powtórki postów z części k są w części k + 9, więc obie musi ocenić
ta sama osoba. Jeśli oceniających jest więcej, trzeba to podać w pracy: kappa z powtórek mierzy zgodność każdej osoby z sobą, a nie między osobami.

DRUGA OSOBA (26.12.2026, przed etykietami autora i przed policzeniem jakichkolwiek wyników modeli): części 1-3 (90 postów) oceniła osoba bez wiedzy
o kryptowalutach. Jej oceny leżą w data/labels/osoba_2 i NIE wchodzą do wyniku głównego: 30 z 90 postów oznaczyła jako "nie da się ocenić" (przy takim
tempie nie byłoby wymaganych 400 ocen), a zgodność z odczytem Claude'a zrobionym bez wglądu w wyniki modeli to kappa 0,34. Główne etykiety daje autor
(wszystkie 18 części, bez zaglądania w oceny tej osoby). Krok "agreement" podaje potem zgodność obu osób na tych 90 postach - opisowo, bez progu.

Uruchomienie z katalogu głównego repo:
    python -m src.sentiment.human_labels make        # tworzy arkusz (nie nadpisuje istniejącego)
    python -m src.sentiment.human_labels app         # ten sam zestaw jako aplikacja HTML (działa lokalnie, bez sieci)
    python -m src.sentiment.human_labels evaluate    # po wypełnieniu (arkusz i/lub plik z aplikacji w data/labels/)
    python -m src.sentiment.human_labels agreement   # zgodność autora z drugą osobą (części 1-3)
"""
from __future__ import annotations

import argparse
import glob
import os
import re

import numpy as np
import pandas as pd

from src.sentiment.nlp import OUT_DIR

DIR = os.path.join("data", "labels")
SHEET = os.path.join(DIR, "etykiety_reczne.xlsx")
SECOND = os.path.join(DIR, "osoba_2")                                # oceny drugiej osoby: tylko do zgodności między osobami
SAFE = os.path.join(DIR, "etykiety_reczne.csv")                    # same numery i etykiety, bez treści - do repo
APP = os.path.join(DIR, "etykiety_aplikacja.html")
APP_CSV = os.path.join(DIR, "etykiety_z_aplikacji.csv")            # plik pobrany z aplikacji
PL = os.path.join(DIR, "tlumaczenia_pl.json")                       # numer pierwszego wystąpienia postu -> tłumaczenie (cudze posty, nie do repo)
PARTS = 18                                                         # parzysta; po 30 postów
KEY = os.path.join(OUT_DIR, "human_labels_key.parquet")
SCORES = os.path.join(OUT_DIR, "distill_test_scores.parquet")
CORPORA, N_DIFF, N_SAME, N_REP, SEED = ("reddit", "bluesky"), 150, 100, 20, 7
CODES = {1: -1, 2: 0, 3: 1}
FIRST = 5                                                          # pierwszy wiersz z postem w arkuszu
MODELS = {"rob": "Twitter-RoBERTa", "stu": "uczeń (własny)", "old": "poprzedni własny (StockTwits)", "llm": "LLM (Qwen3-4B)"}

EN = set("the a an is are was be to of and in on for it this that you i my we will with at from have has not what how if they as just can but do so more why".split())
OTHER = set("der die das und ist nicht ein eine von mit für auf den im zu le la les des et est une dans pour sur qui du el los las en por para una con del que de di il per non che um uma os no na como mais em het een van niet op te jest nie się na do że".split()) - EN


def english(t: str) -> bool:
    w = re.findall(r"[^\W\d_]+", t.lower())
    ascii_share = np.mean([c.isascii() for c in re.sub(r"[^\w]", "", t)] or [0])
    return len(w) >= 4 and ascii_share > 0.97 and sum(x in EN for x in w) > sum(x in OTHER for x in w)


def sample() -> pd.DataFrame:
    from src.sentiment.distill import P, data
    t = data()["test"]
    t = t[t["corpus"].isin(CORPORA)]
    t = t[~t["text"].str.lower().str.strip().duplicated() & t["text"].map(english)].copy()
    t["diff"] = t[P].to_numpy().argmax(1) != t[["r_neg", "r_neu", "r_pos"]].to_numpy().argmax(1)
    rng = np.random.default_rng(SEED)
    parts = []
    for (c, d), g in t.groupby(["corpus", "diff"]):
        n = N_DIFF if d else N_SAME
        parts.append(g.sample(n=n, random_state=int(rng.integers(2**31))).assign(stratum=f"{c}_{'różne' if d else 'zgodne'}", weight=len(g) / n))
        print(f"  {c:8s} {'różne ' if d else 'zgodne'} dostępne {len(g):6d}, wylosowane {n}")
    s = pd.concat(parts)
    s = s.iloc[rng.permutation(len(s))].rename_axis("key").reset_index()
    s["repeat_of"] = -1
    early = s.index[:300]                                          # powtórki tylko z początku, wstawione na końcu
    rep = np.concatenate([rng.choice(early[s.loc[early, "corpus"] == c], N_REP, replace=False) for c in CORPORA])
    tail = pd.concat([s.iloc[400:], s.loc[rep].assign(repeat_of=s.loc[rep, "key"])])
    s = pd.concat([s.iloc[:400], tail.iloc[rng.permutation(len(tail))]], ignore_index=True)
    s["nr"] = np.arange(1, len(s) + 1)
    stu = pd.read_parquet(SCORES).set_index("key")["stu"]
    s["stu"] = s["key"].map(stu)
    assert s["stu"].notna().all()
    return s


def write_sheet(s: pd.DataFrame, path: str) -> None:
    from openpyxl import Workbook
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
    from openpyxl.formatting.rule import FormulaRule
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Protection, Side
    from openpyxl.worksheet.datavalidation import DataValidation
    F = lambda **k: Font(name="Arial", size=k.pop("size", 11), **k)
    fill = lambda c: PatternFill("solid", start_color=c, end_color=c)
    top, last = Alignment(wrap_text=True, vertical="top"), FIRST + len(s) - 1
    line, colors = Border(bottom=Side(style="thin", color="D9D9D9")), {1: "F8D7DA", 2: "E7E6E6", 3: "D4EDDA", 0: "FFF3CD"}
    wb = Workbook()

    w = wb.active
    w.title = "Etykiety"
    w["A1"], w["A1"].font = "Czego autor spodziewa się po cenie?", F(size=14, bold=True)
    w["A2"], w["A2"].font = "1 = spadek    2 = neutralnie    3 = wzrost    0 = nie da się ocenić.   Wpisz cyfrę w żółtej kolumnie i naciśnij Enter.", F()
    w["A3"], w["A3"].font = f'="Zrobione: "&COUNT(C{FIRST}:C{last})&" z "&ROWS(C{FIRST}:C{last})', F(bold=True)
    for c, h in zip("ABCD", ["Nr", "Post", "Etykieta", "Uwagi (niekonieczne)"]):
        x = w[f"{c}{FIRST - 1}"]
        x.value, x.font, x.fill, x.alignment = h, F(bold=True, color="FFFFFF"), fill("404040"), Alignment(vertical="center", horizontal="center" if c in "AC" else "left")
    for i, (nr, text) in enumerate(zip(s["nr"], s["text"]), start=FIRST):
        t = re.sub(r"\s*\n\s*", "\n", ILLEGAL_CHARACTERS_RE.sub("", text)).strip()
        w.cell(i, 1, int(nr)).alignment = Alignment(vertical="top", horizontal="center")
        b = w.cell(i, 2)
        b.value, b.data_type, b.alignment = t, "s", top              # "s": post zaczynający się od "=" to nie formuła
        w.cell(i, 3).fill, w.cell(i, 3).alignment = fill("FFFF99"), Alignment(vertical="top", horizontal="center")
        w.cell(i, 4).alignment = top
        for c in range(1, 5):
            w.cell(i, c).font, w.cell(i, c).border = F(bold=c == 3, color="808080" if c == 1 else "000000"), line
        for c in (3, 4):
            w.cell(i, c).protection = Protection(locked=False)
        w.row_dimensions[i].height = 15.5 * max(1, sum(int(np.ceil(max(len(p), 1) / 88)) for p in t.split("\n"))) + 6
    for c, k in zip("ABCD", (7, 95, 11, 30)):
        w.column_dimensions[c].width = k
    w.row_dimensions[FIRST - 1].height = 22
    w.freeze_panes = f"A{FIRST}"
    dv = DataValidation(type="list", formula1='"1,2,3,0"', allow_blank=True, showErrorMessage=True,
                        errorTitle="Tylko 1, 2, 3 albo 0", error="1 = spadek, 2 = neutralnie, 3 = wzrost, 0 = nie da się ocenić")
    w.add_data_validation(dv)
    dv.add(f"C{FIRST}:C{last}")
    for k, col in colors.items():
        w.conditional_formatting.add(f"C{FIRST}:C{last}", FormulaRule(formula=[f"AND(ISNUMBER(C{FIRST}),C{FIRST}={k})"], fill=fill(col)))
    w.protection.sheet = True                                       # bez hasła: chroni tylko przed przypadkową zmianą treści
    w.protection.formatColumns = w.protection.formatRows = False
    w.page_setup.orientation, w.page_setup.fitToWidth, w.page_setup.fitToHeight = "landscape", 1, 0
    w.sheet_properties.pageSetUpPr.fitToPage = True
    w.print_title_rows = f"{FIRST - 1}:{FIRST - 1}"

    q = wb.create_sheet("Instrukcja", 0)
    q.sheet_view.showGridLines = False
    q.column_dimensions["A"].width, q.column_dimensions["B"].width, q.column_dimensions["C"].width = 24, 70, 48
    r = 1

    def put(a, b=None, c=None, bold=False, size=11, color=None, h=None):
        nonlocal r
        for col, v in zip("ABC", (a, b, c)):
            if v is not None:
                x = q[f"{col}{r}"]
                x.value, x.font, x.alignment = v, F(bold=bold or (col == "A" and b is not None), size=size), top
                if color:
                    x.fill = fill(color)
        if h:
            q.row_dimensions[r].height = h
        r += 1

    put("Ręczne etykiety postów o kryptowalutach", bold=True, size=14, h=24)
    q["A1"].alignment = Alignment(vertical="center")
    put("Pytanie", "Czego autor postu spodziewa się po cenie kryptowaluty, o której pisze?")
    put("Co wypełniasz", "Tylko żółtą kolumnę „Etykieta” w arkuszu „Etykiety”: wpisz cyfrę i naciśnij Enter. Uwagi są niekonieczne.", h=31)
    r += 1
    put("Etykieta", "Kiedy", "Przykład (wymyślony)", bold=True, color="D9D9D9")
    put("1 = spadek", "Autor spodziewa się spadku albo się go boi: ostrzega, sprzedaje, pisze o bańce.", "„Sprzedałem wszystko, to dopiero początek zjazdu.”", color=colors[1], h=31)
    put("2 = neutralnie", "Informacja, pytanie, żart, reklama, spór o technologię albo post nie na temat. Także wtedy, gdy autor widzi równe szanse w obie strony.", "„Jaki portfel sprzętowy polecacie?”", color=colors[2], h=46)
    put("3 = wzrost", "Autor spodziewa się wzrostu: kupuje, zachęca do kupna, cieszy się z rosnącej ceny.", "„Dokupiłem na dołku, 200 tys. w tym roku.”", color=colors[3], h=31)
    put("0 = nie da się ocenić", "Post niezrozumiały, urwany albo w języku, którego nie znasz.", "„gm :: 4/4 >> link”", color=colors[0], h=31)
    r += 1
    put("Zasady", bold=True)
    for a, b, h in [("Liczy się tekst", "Oceniaj to, co autor napisał, a nie to, co sam myślisz o rynku ani co stało się potem z ceną.", 31),
                    ("Nagłówki newsów", "2, chyba że nagłówek sam zapowiada kierunek („analityk: bitcoin spadnie do 50 tys.” to 1).", 31),
                    ("Dobre i złe wiadomości", "Suchy fakt („fundusz kupił BTC”) to 2. Gdy autor wyraźnie się cieszy albo martwi („fundusz kupuje, lecimy! 🚀”): 3 albo 1.", 31),
                    ("Ironia", "Oceniaj to, co autor naprawdę myśli. Gdy nie masz pewności: 2.", None),
                    ("Kilka monet", "Oceniaj nastawienie do tej, o której jest najwięcej; gdy sprzeczne: 2.", None),
                    ("Tempo", "Pierwsze wrażenie wystarczy. Możesz robić przerwy i zapisywać plik w dowolnym momencie.", 31),
                    ("Powtórki", "Kilkadziesiąt postów pojawi się drugi raz. To celowe; oceń je od nowa, nie szukaj poprzedniej odpowiedzi.", 31),
                    ("Bez podpowiedzi", "Nie sprawdzaj daty ani źródła postu i nie pytaj o niego żadnego modelu.", None)]:
        put(a, b, h=h)
    r += 1
    put("Postęp", bold=True)
    rng = f"Etykiety!$C${FIRST}:$C${last}"
    for a, f in [("Zrobione", f"=COUNT({rng})"), ("Zostało", f"=ROWS({rng})-COUNT({rng})"), ("1 = spadek", f"=COUNTIF({rng},1)"),
                 ("2 = neutralnie", f"=COUNTIF({rng},2)"), ("3 = wzrost", f"=COUNTIF({rng},3)"), ("0 = nie da się ocenić", f"=COUNTIF({rng},0)")]:
        put(a, f)
        q[f"B{r - 1}"].alignment, q[f"B{r - 1}"].number_format = Alignment(horizontal="left"), "0"
    wb.active = 0
    wb["Etykiety"].sheet_view.selection[-1].activeCell = wb["Etykiety"].sheet_view.selection[-1].sqref = f"C{FIRST}"
    wb["Etykiety"].sheet_view.tabSelected = False
    wb.save(path)


def make() -> None:
    if os.path.exists(SHEET):
        raise SystemExit(f"{SHEET} już istnieje - nie nadpisuję, mogą w nim być etykiety")
    from src.sentiment.distill import score
    os.makedirs(DIR, exist_ok=True)
    s = sample()
    p = score(os.path.join("models", "crypto_sentiment", "roberta_ft"), s["text"].tolist())
    s["old"] = p[:, 2] - p[:, 0]
    s[["nr", "key", "repeat_of", "corpus", "created", "text", "stratum", "weight", "rob", "stu", "old", "llm"]].to_parquet(KEY, index=False)
    write_sheet(s, SHEET)
    print(f"{len(s)} wierszy -> {SHEET}")


def parts(s: pd.DataFrame, n: int = PARTS) -> pd.Series:
    """Numer części (1..n) dla każdego wiersza; części są równe i mają podobny skład warstw. Powtórka postu z części k trafia do części k + n/2:
    w jednej małej części byłaby kilka postów dalej, więc ocena z pamięci zawyżałaby zgodność z samym sobą."""
    half, size = n // 2, len(s) // n
    assert n % 2 == 0 and size * n == len(s)
    u = s[s["repeat_of"] < 0]
    u = u.assign(rep=u["key"].isin(s["repeat_of"]), los=np.random.default_rng(SEED).random(len(u))).sort_values(["stratum", "los"])
    r, o = u.loc[u["rep"], "key"], u.loc[~u["rep"], "key"]
    k = pd.Series(np.arange(len(r)) % half + 1, index=r)
    room = {p: size - int((k == (p - 1) % half + 1).sum()) for p in range(1, n + 1)}      # miejsca po wpisaniu powtarzanych postów
    k = pd.concat([k, pd.Series([p for i in range(size) for p in room if i < room[p]], index=o)])
    return s["key"].map(k) + half * (s["repeat_of"] >= 0)


def posts() -> pd.DataFrame:
    """Posty dla oceniającego: numer, treść, tłumaczenie i część."""
    import json
    s = pd.read_parquet(KEY).sort_values("nr").reset_index(drop=True)
    assert s["nr"].tolist() == list(range(1, len(s) + 1))
    s["post"] = [re.sub(r"\s*\n\s*", "\n", t).strip() for t in s["text"]]
    pl = {int(k): v for k, v in json.load(open(PL, encoding="utf-8")).items()} if os.path.exists(PL) else {}
    s["pl"] = [pl.get(int(n), "") for n in s.groupby("key")["nr"].transform("min")]
    s["part"] = parts(s)
    return s[["nr", "post", "pl", "part"]]


def app() -> None:
    """Aplikacja dostaje tylko numery i treść postów (plus oceny wpisane już w arkuszu) - bez źródła, dat, wyników
    modeli i informacji, które posty są powtórkami. Powstaje całość i ten sam zestaw w PARTS plikach."""
    import hashlib
    import json
    s = posts()
    lab = read_labels(SHEET).dropna().astype(int) if os.path.exists(SHEET) else pd.Series(dtype=int)
    page = open(os.path.join(os.path.dirname(__file__), "label_app.html"), encoding="utf-8").read()
    for i, g in [(0, s)] + list(s.groupby("part")):
        out, csv = (re.sub(r"(\.\w+)$", rf"_{i:02d}_z_{PARTS}\1" if i else r"\1", x) for x in (APP, APP_CSV))
        pos = {int(n): k for k, n in enumerate(g["nr"], start=1)}
        d = {"id": hashlib.sha256("\0".join(g["post"]).encode()).hexdigest()[:10], "file": os.path.basename(csv), "part": f"Część {i} z {PARTS}" if i else "",
             "nr": [int(n) for n in g["nr"]], "posts": g["post"].tolist(), "pl": g["pl"].tolist(), "labels": {str(pos[k]): int(v) for k, v in lab.items() if k in pos}}
        with open(out, "w", encoding="utf-8") as f:
            f.write(page.replace("__DATA__", json.dumps(d, ensure_ascii=False).replace("<", "\\u003c")))
        print(f"{len(g)} postów, {(g['pl'] != '').sum()} z tłumaczeniem, {len(d['labels'])} ocen z arkusza -> {out}")


# --- ocena ------------------------------------------------------------------------------------

def read_labels(path: str) -> pd.Series:
    if path.endswith(".csv"):
        d = pd.read_csv(path, encoding="utf-8-sig")[["nr", "label"]]
    else:
        d = pd.read_excel(path, sheet_name="Etykiety", header=None, skiprows=FIRST - 1, usecols="A,C")
        d.columns = ["nr", "label"]
    d["label"] = pd.to_numeric(d["label"], errors="coerce")
    bad = d["label"].notna() & ~d["label"].isin([0, 1, 2, 3])
    if bad.any():
        raise SystemExit(f"Złe etykiety w postach nr {d.loc[bad, 'nr'].tolist()}")
    return d.set_index("nr")["label"]


def all_labels() -> pd.Series:
    """Oceny ze wszystkich plików z aplikacji (całość i części) i z arkusza; przy różnicy ważniejszy nowszy plik z aplikacji, na końcu arkusz."""
    app_csv = sorted(glob.glob(APP_CSV.replace(".csv", "*.csv")), key=os.path.getmtime, reverse=True)
    out = pd.Series(dtype=float)
    for p in app_csv + [SHEET] * os.path.exists(SHEET):
        v = read_labels(p).dropna()
        if len(v):
            both = out.index.intersection(v.index)
            print(f"{p}: {len(v)} ocen, w tym {len(both)} już wczytanych, różnych: {int((out[both] != v[both]).sum())}")
            out = out.combine_first(v)
    if out.empty:
        raise SystemExit(f"Brak etykiet: wypełnij {SHEET} albo przenieś pliki {os.path.basename(APP_CSV)} do {DIR}")
    return out


def agreement(B: int = 2000) -> dict:
    """Zgodność autora z drugą osobą na tych samych postach (kappa z wagami kwadratowymi, posty z oceną 1-3 u obu osób)."""
    from sklearn.metrics import cohen_kappa_score
    b = pd.concat([read_labels(p) for p in sorted(glob.glob(os.path.join(SECOND, "*.csv")))]).dropna()
    d = pd.DataFrame({"a": all_labels(), "b": b}).dropna().astype(int)
    if d.empty:
        raise SystemExit("Brak postów ocenionych przez obie osoby")
    k = lambda x: cohen_kappa_score(x["a"], x["b"], weights="quadratic", labels=[1, 2, 3])
    v, rng = d[(d > 0).all(axis=1)], np.random.default_rng(0)
    boot = [k(v.iloc[rng.integers(0, len(v), len(v))]) for _ in range(B)]
    res = {"wspólne": len(d), "bez zer": len(v), "zgodne": float((v["a"] == v["b"]).mean()), "kappa": float(k(v)),
           "od": float(np.nanquantile(boot, .025)), "do": float(np.nanquantile(boot, .975)), "zera autora": int((d["a"] == 0).sum()), "zera drugiej osoby": int((d["b"] == 0).sum())}
    print(pd.crosstab(d["a"], d["b"]).to_string())
    print(res)
    return res


def _corr(x, y, w) -> float:
    c = lambda a, b: np.average((a - np.average(a, weights=w)) * (b - np.average(b, weights=w)), weights=w)
    return c(x, y) / np.sqrt(c(x, x) * c(y, y))


def _stats(d: pd.DataFrame) -> dict[str, float]:
    from sklearn.metrics import roc_auc_score
    y, w, b = d["y"].to_numpy(float), d["w"].to_numpy(), d["y"].to_numpy() != 0
    out = {}
    for m in MODELS:
        x = d[m].to_numpy(float)
        out[f"kor_{m}"] = _corr(x, y, w)
        out[f"auc_{m}"] = roc_auc_score(y[b] > 0, x[b], sample_weight=w[b])
    return out


def evaluate(path: str | None = None, key: str = KEY, B: int = 2000, save: bool = True) -> dict:
    from sklearn.metrics import cohen_kappa_score
    K = pd.read_parquet(key)
    K["label"] = K["nr"].map(read_labels(path) if path else all_labels())
    print(f"Ocenione: {K['label'].notna().sum()} z {len(K)}; nie da się ocenić (0): {(K['label'] == 0).sum()}")
    first = K[K["repeat_of"] < 0].set_index("key")["label"]
    rep = K[K["repeat_of"] >= 0]
    pair = pd.DataFrame({"a": rep["repeat_of"].map(first).to_numpy(), "b": rep["label"].to_numpy()})
    pair = pair[pair.isin([1, 2, 3]).all(axis=1)].astype(int)
    kappa = cohen_kappa_score(pair["a"], pair["b"], weights="quadratic", labels=[1, 2, 3]) if len(pair) > 9 else np.nan
    d = K[(K["repeat_of"] < 0) & K["label"].isin([1, 2, 3])].copy()
    d["y"] = d["label"].map(CODES)
    # wagi: posty bez etykiety zmniejszają warstwę, więc skalujemy do jej pełnej wielkości; korpusy po połowie
    size = K[K["repeat_of"] < 0].groupby("stratum")["weight"].sum()
    d["w"] = d["stratum"].map(size) / d.groupby("stratum")["y"].transform("size")
    d["w"] /= d.groupby("corpus")["w"].transform("sum")
    print("Rozkład etykiet (ważony):", {k: round(float(d.loc[d['y'] == v, 'w'].sum() / d['w'].sum()), 3) for k, v in (("spadek", -1), ("neutralnie", 0), ("wzrost", 1))})
    rng, rows = np.random.default_rng(0), []
    res = {"n": len(d), "kappa": kappa}
    for lab, g in [("razem", d)] + list(d.groupby("corpus")):
        real, groups = _stats(g), [x for _, x in g.groupby("stratum")]
        boot = pd.DataFrame([_stats(pd.concat([x.iloc[rng.integers(0, len(x), len(x))] for x in groups])) for _ in range(B)])
        for m, name in MODELS.items():
            row = {"korpus": lab, "model": name, "n": len(g)}
            for k in ("kor", "auc"):
                diff = boot[f"{k}_{m}"] - boot[f"{k}_rob"]
                row |= {k: real[f"{k}_{m}"], f"{k} − RoBERTa": real[f"{k}_{m}"] - real[f"{k}_rob"], f"{k} CI od": diff.quantile(.025), f"{k} CI do": diff.quantile(.975)}
            rows.append(row)
    T = pd.DataFrame(rows)
    main_row = T[(T["korpus"] == "razem") & (T["model"] == MODELS["stu"])].iloc[0]
    valid = len(d) >= 400 and kappa >= 0.6
    res |= {"valid": bool(valid), "accepted": bool(valid and main_row["kor CI od"] > 0), "table": T}
    print(T.round(3).to_string(index=False))
    print(f"Zgodność z samym sobą: kappa {kappa:.2f} ({len(pair)} par)")
    print("WYNIK:", ("uczeń ZASTĘPUJE Twitter-RoBERTa" if res["accepted"] else "zostaje Twitter-RoBERTa") if valid else "za mało etykiet albo za niska kappa - bez rozstrzygnięcia")
    if save:
        K[["nr", "label"]].to_csv(SAFE, index=False)
        T.to_csv(os.path.join(OUT_DIR, "human_labels_results.csv"), index=False)
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["make", "app", "evaluate", "agreement"])
    {"make": make, "app": app, "evaluate": evaluate, "agreement": agreement}[ap.parse_args().step]()
