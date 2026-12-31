"""Kontrola liczb w tekstach: czy liczba w zdaniu zgadza się z wynikiem, z którego pochodzi.

Każdy wiersz mapy (thesis/raport/mapa_kontroli_liczb.csv) wskazuje jedną liczbę w tekście i dokładnie jedno jej źródło. Mapę zrobiono ręcznie; skrypt nigdy nie szuka
źródła po samej wartości. Kolumny mapy:
- text_file, sentence_fragment, number, position: plik, fragment zdania (musi wystąpić w pliku dokładnie raz), liczba i to, która to liczba w tym fragmencie,
- result_file, address, operation, scale: źródło. Operacje: notebook (komórka tabeli albo linia tekstu, adres z number_sources.py), json (pole pliku),
  csv (pytanie i kolumna rejestru testów), csv_count (liczba wierszy rejestru spełniających warunek). Skala 100 zamienia ułamek na procenty.
Reguła zaokrąglenia: liczba ma tyle miejsc, ile stoi w tekście. Gdy źródłem jest tabela notebooka, dochodzi połowa jej ostatniego miejsca, bo tabela też jest zaokrąglona.
Liczba po znaku < albo > jest progiem: źródło musi być po właściwej stronie.
Liczba bez znaku w tekście („niższa o 1,6%”) jest porównywana z wartością bezwzględną.

Wynik ma trzy listy: zgodne, niezgodne i bez źródła. Na trzeciej są liczby wyglądające na wynik (ułamek dziesiętny albo procent), których nie ma w mapie. Liczby całkowite bez
procentu (daty, horyzonty, numery sekcji, liczebności) i poziomy 1; 2,5; 5; 90; 95; 99% są tylko zliczane. Pliki składane automatycznie z wyników sprawdza się inaczej:
raport „od surowych do H8” składamy jeszcze raz i porównujemy, a syntezę dowodów i wyniki negatywne kontroluje `python -m src.summary.evidence_summary --check`.

    python -m src.summary.number_check      (CPU, kilka sekund; kod wyjścia 1, gdy jest niezgodność)
"""
from __future__ import annotations

import argparse
import csv
import re
from collections import Counter
from functools import lru_cache
from pathlib import Path

from src.summary.number_sources import SEP, json_index, notebook_index

ROOT = Path(__file__).resolve().parents[2]
RAPORT = ROOT / "thesis" / "raport"
DEFAULT_MAP = RAPORT / "mapa_kontroli_liczb.csv"
DEFAULT_RESULTS = RAPORT / "wyniki_kontroli_liczb.csv"
DEFAULT_REPORT = RAPORT / "kontrola_liczb.md"
JOURNAL = "thesis/raport/dziennik_i_plan.md"
TOKEN = re.compile(r"\d+(?: \d{3})*(?:[,.]\d+)?")
DATE = re.compile(r"\d{4}-\d{2}(?:-\d{2})?|\d{1,2}\.\d{1,2}(?:\.\d{4})?(?![\d%])|\b(?:0?[1-9]|1[0-2])\.20\d{2}|v?\d+\.\d+\.\d+|`[^`]*`|https?://\S+")
LEVELS = {"1", "2,5", "5", "90", "95", "99", "2.5"}


def number_value(text: str) -> float:
    return float(re.sub(r"[^0-9.\-]", "", text.replace("−", "-").replace(",", ".")))


def agrees(text: str, source: float, half: float = 0.0, before: str = "") -> bool:
    """Czy liczba z tekstu jest zaokrągleniem źródła; half to połowa ostatniego miejsca pokazanego w tabeli, before to znak stojący przed liczbą."""
    text = text.strip()
    if before == "<":
        return abs(source) < number_value(text)
    if before == "≤":
        return abs(source) <= number_value(text) + 0.5 * 10.0 ** -len(text.replace(",", ".").partition(".")[2])
    if before == ">":
        return abs(source) >= number_value(text) - 1e-9
    places = len(text.replace(",", ".").partition(".")[2])
    if text[0] not in "−-+":
        source = abs(source)
    return abs(source - number_value(text)) <= 0.5 * 10.0 ** -places + half + 1e-9


@lru_cache(maxsize=None)
def registry(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def read_source(root: Path, row: dict[str, str]) -> tuple[float, float]:
    """Wartość źródła i połowa jej ostatniego miejsca (0 dla plików z pełną dokładnością)."""
    path, address, operation = root / row["result_file"], row["address"], row["operation"]
    if operation == "notebook":
        return notebook_index(path)[address]
    if operation == "json":
        return json_index(path)[address], 0.0
    if operation == "csv":
        question, column = address.split(SEP)
        found = [r for r in registry(path) if r["pytanie"] == question]
        if len(found) != 1:
            raise KeyError(address)
        return float(found[0][column]), 0.0
    if operation == "csv_count":
        if not address:
            return float(len(registry(path))), 0.0
        column, limit = address.split("<")
        return float(sum(float(r[column]) < float(limit) for r in registry(path) if r[column])), 0.0
    raise ValueError(f"nieznana operacja {operation}")


def check_row(root: Path, row: dict[str, str]) -> dict:
    """Status jednego wiersza mapy; miejsce to położenie liczby w pliku (do liczenia pokrycia)."""
    result = {**row, "source_value": "", "status": "niezgodne", "details": "", "miejsce": -1}
    path, fragment, scale = root / row["text_file"], row["sentence_fragment"], float(row["scale"])
    text = path.read_text(encoding="utf-8") if path.is_file() else ""
    if text.count(fragment) != 1:
        return {**result, "details": f"fragment występuje w pliku {text.count(fragment)} razy, a powinien raz"}
    tokens = list(TOKEN.finditer(fragment))
    k = int(row["position"]) - 1
    if not 0 <= k < len(tokens) or tokens[k].group(0) != row["number"].lstrip("−-+≈ "):
        return {**result, "details": "na wskazanej pozycji stoi inna liczba"}
    result["miejsce"] = text.index(fragment) + tokens[k].start()
    try:
        value, half = read_source(root, row)
    except (KeyError, ValueError, FileNotFoundError) as error:
        return {**result, "status": "bez źródła", "details": f"nie ma już takiego adresu ({type(error).__name__})"}
    good = agrees(row["number"], value * scale, half * scale, fragment[:tokens[k].start()].rstrip()[-1:])
    return {**result, "source_value": f"{value * scale:.6g}", "status": "zgodne" if good else "niezgodne"}


def text_area(rel: str, text: str) -> tuple[int, int]:
    """Zakres pliku objęty kontrolą: z dziennika tylko tabela hipotez na początku, z reszty całość (w plikach .py sam TEKST)."""
    if rel == JOURNAL:
        start = text.index("| H1")
        return start, text.index("\n\n", start)
    if rel.endswith(".py"):
        start = text.index('"""', text.index("TEXT"))
        return start, text.index('"""', start + 3)
    return 0, len(text)


def unmapped(root: Path, checked: list[dict]) -> tuple[list[tuple[str, int, str, str]], Counter]:
    """Liczby wyglądające na wynik, których nie ma w mapie, oraz liczba pozostałych (opisowych) w każdym pliku."""
    missing, descriptive = [], Counter()
    for rel in dict.fromkeys(r["text_file"] for r in checked):
        text = (root / rel).read_text(encoding="utf-8")
        start, end = text_area(rel, text)
        covered = {r["miejsce"] for r in checked if r["text_file"] == rel}
        skip = [m.span() for m in DATE.finditer(text)]
        for m in TOKEN.finditer(text, start, end):
            if m.start() in covered:
                continue
            percent = text[m.end():m.end() + 1] == "%"
            thousands = "karta_" in rel and re.fullmatch(r"\d{1,3}(?:,\d{3})+", m.group(0))          # angielski zapis tysięcy
            looks = not thousands and (percent or "," in m.group(0) or "." in m.group(0)) and not (percent and m.group(0) in LEVELS)
            if not looks or any(a <= m.start() < b for a, b in skip):
                descriptive[rel] += 1
                continue
            context = re.sub(r"\s+", " ", text[max(0, m.start() - 60):m.end() + 40])
            missing.append((rel, text.count("\n", 0, m.start()) + 1, m.group(0) + "%" * percent, context))
    return missing, descriptive


def generated_reports(root: Path) -> list[tuple[str, bool]]:
    """Raport składany z zapisanego wyniku: czy plik jest taki sam jak złożony dziś."""
    import json
    from src.summary.raw_to_h8 import render_report
    result = json.loads((root / "data/processed/summary/raw_to_h8.json").read_text(encoding="utf-8"))
    name = "thesis/raport/od_surowych_do_h8.md"
    return [(name, (root / name).read_text(encoding="utf-8").strip() == render_report(result).strip())]


def pre_etf_statements(root: Path) -> list[tuple[str, int, str]]:
    candidates: list[tuple[str, int, str]] = []
    files = sorted((root / "src").rglob("*conclusions.py")) + sorted((root / "thesis" / "raport").glob("*.md"))
    pre_markers = ("przed etf", "sprzed etf", "przed 11.01.2024", "przed nimi", "before etf", "wcześniej")
    post_only_markers = ("tylko po etf", "wyłącznie po etf", "jedynie po etf", "tylko po wejściu etf", "wyłącznie po wejściu etf", "jedynie po wejściu etf")
    topic_markers = ("h8", "h5", "niezgod", "rozrzut", "nastroj", "warstw", "var/es", "ryzyk", "zmienno", "reżim", "regim", "model", "trafnoś", "strat", "sygnał", "efekt")
    failure_markers = ("nie dział", "nie pomag", "nie popraw", "nie ma", "nie było", "nie widać", "nie różni", "nie wnosi", "nie przewid", "nie zapowiada", "nie miał znaczenia", "nie jest istot", "brak istotn", "rozrzut nie", "przed etf-ami nie", "t \u2248 0,2", "szkod", "gors", "brak", "traci", "przegryw", "znika", "bez efektu", "bez niej", "tylko po", "jedynie po")
    for path in files:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
        rel = str(path.relative_to(root)).replace("\\", "/")
        if rel.endswith("/kontrola_liczb.md"):
            continue
        if rel.endswith("dziennik_i_plan.md"):
            lines = lines[:next((i for i, line in enumerate(lines) if line.startswith("## 2.")), len(lines))]
        for line_no, line in enumerate(lines, start=1):
            low = line.casefold()
            if "etf" not in low or not (any(marker in low for marker in pre_markers) or any(marker in low for marker in post_only_markers)):
                continue
            line_has_topic = any(marker in low for marker in topic_markers)
            if not line_has_topic or not any(marker in low for marker in failure_markers):
                continue
            pieces = re.split(r"(?<=[.!?])\s+(?=(?:[A-Z\u0100-\u017f*\u201e]))", line.strip())
            for piece in pieces:
                sentence = piece.strip().replace('TEXT = """', "").replace('"""', "")
                sentence_low = sentence.casefold()
                if sentence.rstrip("* ").endswith("?"):
                    continue
                pre_or_post_only = any(marker in sentence_low for marker in pre_markers) or any(marker in sentence_low for marker in post_only_markers)
                if pre_or_post_only and (line_has_topic or any(marker in sentence_low for marker in topic_markers)) and any(marker in sentence_low for marker in failure_markers):
                    candidates.append((rel, line_no, sentence))
    return candidates


def write_report(path: Path, checked: list[dict], missing: list, descriptive: Counter, generated: list, statements: list) -> None:
    by = {s: [r for r in checked if r["status"] == s] for s in ("zgodne", "niezgodne", "bez źródła")}
    lines = ["# Kontrola liczb w tekstach", "", "Plik tworzy `python -m src.summary.number_check`. Zasady są opisane na początku skryptu, a źródło każdej liczby w `mapa_kontroli_liczb.csv`.", "",
             f"Sprawdzono **{len(checked)}** liczb: zgodne **{len(by['zgodne'])}**, niezgodne **{len(by['niezgodne'])}**. Bez źródła: **{len(by['bez źródła']) + len(missing)}**.", "",
             "| Plik | Zgodne | Niezgodne | Bez źródła | Opisowe (niesprawdzane) |", "|---|---:|---:|---:|---:|"]
    for rel in dict.fromkeys(r["text_file"] for r in checked):
        n = Counter(r["status"] for r in checked if r["text_file"] == rel)
        lines.append(f"| {rel} | {n['zgodne']} | {n['niezgodne']} | {n['bez źródła'] + sum(m[0] == rel for m in missing)} | {descriptive[rel]} |")
    lines += [""] + [f"Raport składany automatycznie `{name}`: {'zgodny z zapisanym wynikiem' if good else 'NIEAKTUALNY, trzeba złożyć go jeszcze raz'}." for name, good in generated]
    lines += ["", "## Niezgodne", ""] + ([f"- {r['text_file']}: „{r['sentence_fragment']}”, liczba {r['number']}, źródło {r['source_value'] or 'brak'} {r['details']}".rstrip() for r in by["niezgodne"]] or ["Brak."])
    lines += ["", "## Bez źródła", "", "Liczby wyglądające na wynik, dla których nie wskazano źródła. Nie są przez to błędne: trzeba je sprawdzić ręcznie albo dopisać do mapy.", ""]
    lines += [f"- {r['text_file']}: „{r['sentence_fragment']}”, liczba {r['number']}: {r['details']}" for r in by["bez źródła"]]
    lines += [f"- {rel}:{line}, **{number}**: „…{context}…”" for rel, line, number, context in missing] or ([] if by["bez źródła"] else ["Brak."])
    lines += ["", "## Zgodne", "", "Pełna lista ze źródłami jest w `wyniki_kontroli_liczb.csv`.", "", "## Zdania o H8 lub niezgodzie przed ETF-ami", "",
              "Wypisane do ręcznego przejrzenia: te zdania nie mogą obiecywać więcej, niż pokazują wyniki przed ETF-ami.", ""]
    lines += [f"- {source}:{line}: {sentence}" for source, line, sentence in statements] or ["Brak."]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kontrola liczb w tekstach")
    parser.add_argument("--map", type=Path, default=DEFAULT_MAP)
    parser.add_argument("--results", type=Path, default=DEFAULT_RESULTS)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    args = parser.parse_args(argv)
    checked = [check_row(ROOT, row) for row in registry(args.map)]
    missing, descriptive = unmapped(ROOT, checked)
    generated = generated_reports(ROOT)
    with args.results.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, [c for c in checked[0] if c != "miejsce"], extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(checked)
    write_report(args.report, checked, missing, descriptive, generated, pre_etf_statements(ROOT))
    n = Counter(r["status"] for r in checked)
    print(f"Sprawdzono {len(checked)}: zgodne {n['zgodne']}, niezgodne {n['niezgodne']}; bez źródła {n['bez źródła'] + len(missing)}")
    for r in checked:
        if r["status"] != "zgodne":
            print(f"  {r['status']}: {r['text_file']} | {r['sentence_fragment'][:80]} | {r['number']} wobec {r['source_value'] or '-'} {r['details']}")
    for name, good in generated:
        print(f"{name}: {'aktualny' if good else 'NIEAKTUALNY'}")
    return 1 if n["niezgodne"] or n["bez źródła"] or not all(good for _, good in generated) else 0


if __name__ == "__main__":
    raise SystemExit(main())
