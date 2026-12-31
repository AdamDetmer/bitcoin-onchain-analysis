"""Źródła liczb dla kontroli tekstów: komórki tabel i linie tekstu w wykonanych notebookach oraz pola w plikach JSON.

Adres w notebooku ma postać `sekcja ¦ rodzaj ¦ wiersz ¦ kolumna ¦ nr`:
- sekcja: treść ostatniego nagłówka markdown przed komórką (bez krzyżyków),
- rodzaj: `tabela k` albo `tekst k`, numerowane w obrębie sekcji od 1,
- wiersz, kolumna: etykiety tabeli; dla tekstu wierszem jest linia z liczbami zamienionymi na `#`, a kolumną `-`,
- nr: która liczba w komórce albo linii (od 1), np. w `-1.6% (p 0.011)` druga to p.
Adres nie zależy od numeru komórki, więc dołożenie nowej sekcji go nie psuje. Powtórzone adresy dostają dopisek `~2`, `~3`.

Adres w JSON zaczyna się od `/`; w listach rekordów element wskazuje się polami tekstowymi: `/wyniki/[dni=2021]/ci90/0`.
"""
from __future__ import annotations

import json
import re
from functools import lru_cache
from pathlib import Path

SEP = " ¦ "
NUM = re.compile(r"[-+]?\d+(?:\.\d+)?(?:e[-+]?\d+)?")


def normalize(text: str) -> str:
    """Minus typograficzny, przecinek dziesiętny i odstępy w tysiącach -> zapis, który rozumie float."""
    text = text.replace("−", "-").replace("\u202f", " ").replace("\xa0", " ")
    text = re.sub(r"(?<=\d)–(?=\d)", " – ", text)                       # zakres 16–58, nie liczba ujemna
    text = re.sub(r"(?<=\d),(?=\d)", ".", text)
    return re.sub(r"(?<![\d.])(\d{1,3})((?: \d{3})+)(?![\d.])", lambda m: m.group(1) + m.group(2).replace(" ", ""), text)


def numbers(text: str) -> list[tuple[float, float]]:
    """Liczby z komórki wraz z połową ostatniego pokazanego miejsca (tyle mogło zgubić zaokrąglenie w notebooku)."""
    out = []
    for m in NUM.finditer(re.sub(r"(?<![\d.]e)(?<=[\w)\]])-(?=\d)", " ", normalize(text))):
        mantissa, _, exponent = m.group(0).partition("e")
        places = len(mantissa.partition(".")[2]) - int(exponent or 0)
        out.append((float(m.group(0)), 0.5 * 10.0 ** (-places)))
    return out


def _clean(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _table(node) -> tuple[list[str], list[tuple[str, list[str]]]]:
    """Tabela HTML z rozwiniętym rowspan/colspan -> etykiety kolumn i wiersze (etykieta, komórki)."""
    grid: dict[tuple[int, int], tuple[str, bool]] = {}
    trs = node.xpath(".//tr")
    header_rows = {i for i, tr in enumerate(trs) if tr.getparent().tag == "thead"}
    for i, tr in enumerate(trs):
        j = 0
        for cell in tr.xpath("./th|./td"):
            while (i, j) in grid:
                j += 1
            value = (_clean(cell.text_content()), cell.tag == "th")
            for di in range(int(cell.get("rowspan", 1) or 1)):
                for dj in range(int(cell.get("colspan", 1) or 1)):
                    grid[(i + di, j + dj)] = value
            j += int(cell.get("colspan", 1) or 1)
    width = 1 + max((j for _, j in grid), default=-1)
    body = [i for i in range(len(trs)) if i not in header_rows]
    is_label = [all(grid.get((i, j), ("", True))[1] for i in body) for j in range(width)]
    if not any(is_label):                                                   # tabela bez indeksu: etykietą są początkowe kolumny tekstowe
        for j in range(width):
            if any(re.fullmatch(r"[-+−]?[\d.,]+[%x★ ]*", grid.get((i, j), ("", False))[0]) for i in body):
                break
            is_label[j] = True
    columns = []
    for j in range(width):
        parts = []
        for i in sorted(header_rows):
            part = grid.get((i, j), ("", True))[0]
            if part and part not in parts:
                parts.append(part)
        columns.append(" / ".join(parts))
    rows = []
    for i in body:
        label = " / ".join(grid[(i, j)][0] for j in range(width) if is_label[j] and (i, j) in grid and grid[(i, j)][0])
        rows.append((label, [grid.get((i, j), ("", False))[0] if not is_label[j] else None for j in range(width)]))
    return columns, rows


@lru_cache(maxsize=None)
def notebook_index(path: Path) -> dict[str, tuple[float, float]]:
    """Wszystkie liczby notebooka: adres -> (wartość, dokładność zapisu)."""
    from lxml import html
    index: dict[str, tuple[float, float]] = {}
    section, counts = "", {"tabela": 0, "tekst": 0}

    def add(kind: str, row: str, column: str, text: str) -> None:
        for n, value in enumerate(numbers(text), 1):
            base = SEP.join([section, f"{kind} {counts[kind]}", row, column, str(n)])
            address, k = base, 1
            while address in index:
                k += 1
                address = f"{base}~{k}"
            index[address] = value

    for cell in json.loads(path.read_text(encoding="utf-8"))["cells"]:
        if cell["cell_type"] == "markdown":
            heads = [line for line in "".join(cell["source"]).splitlines() if re.match(r"#+ ", line)]
            if heads:
                section, counts = _clean(heads[-1].lstrip("# ")), {"tabela": 0, "tekst": 0}
            continue
        for out in cell.get("outputs", []):
            data = out.get("data", {})
            if "text/html" in data and "<table" in "".join(data["text/html"]):
                for node in html.fromstring("<div>" + "".join(data["text/html"]) + "</div>").xpath(".//table"):
                    counts["tabela"] += 1
                    columns, rows = _table(node)
                    for label, cells in rows:
                        for column, text in zip(columns, cells):
                            if text:
                                add("tabela", label, column, text)
            elif out.get("output_type") == "stream":
                counts["tekst"] += 1
                for line in "".join(out["text"]).splitlines():
                    if line.strip():
                        add("tekst", _clean(NUM.sub("#", normalize(line)))[:110], "-", line)
    return index


def _selector(record: dict) -> str | None:
    fields = [(k, v) for k, v in record.items() if isinstance(v, str) and "/" not in v and len(v) < 80]
    return "[" + ";".join(f"{k}={v}" for k, v in fields[:3]) + "]" if fields else None


@lru_cache(maxsize=None)
def json_index(path: Path) -> dict[str, float]:
    """Wszystkie liczby pliku JSON: adres -> wartość."""
    index: dict[str, float] = {}

    def walk(node, address: str) -> None:
        if isinstance(node, bool) or node is None:
            return
        if isinstance(node, dict):
            for key, value in node.items():
                walk(value, f"{address}/{key}")
        elif isinstance(node, list):
            names = [_selector(x) if isinstance(x, dict) else None for x in node]
            for i, value in enumerate(node):
                walk(value, f"{address}/{names[i] if names[i] and names.count(names[i]) == 1 else i}")
        elif isinstance(node, (int, float)):
            index[address] = float(node)

    walk(json.loads(path.read_text(encoding="utf-8-sig")), "")
    return index
