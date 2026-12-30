"""Generate and validate the thesis-wide evidence summary from the primary test registry.

Run from the repository root:
    python -m src.summary.evidence_summary
    python -m src.summary.evidence_summary --check

`--check` recalculates the primary registry from current processed result files before
checking the generated summary. Use `--skip-source-check` only for a quick artifact check.
The summary keeps unadjusted results separate from BH/BY adjustment across the full
primary-test family. It deliberately does not merge those values with narrower
Romano-Wolf families reported by individual analyses.
"""
from __future__ import annotations

import argparse
import csv
import sys
from collections import defaultdict
from pathlib import Path
from typing import Iterable


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_REGISTRY = ROOT / "thesis" / "raport" / "rejestr_testow.csv"
DEFAULT_OUTPUT = ROOT / "thesis" / "raport" / "synteza_dowodow.md"
H8_PRIMARY = "Nastroje i niezgoda poprawiają VaR/ES po ETF-ach (test główny)"
REQUIRED = {
    "hipoteza", "pytanie", "efekt", "p", "q_BH", "q_BY",
    "istotne_5pct", "po_BH", "po_BY",
}


def _as_bool(value: str, column: str, row_number: int) -> bool:
    normalized = value.strip().lower()
    if normalized in {"true", "1", "yes"}:
        return True
    if normalized in {"false", "0", "no"}:
        return False
    raise ValueError(f"Wiersz {row_number}: niepoprawna wartość {column}={value!r}")


def load_registry(path: Path) -> list[dict[str, object]]:
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        missing = REQUIRED - set(reader.fieldnames or ())
        if missing:
            raise ValueError(f"Brak kolumn w rejestrze: {', '.join(sorted(missing))}")

        rows: list[dict[str, object]] = []
        for row_number, raw in enumerate(reader, start=2):
            row: dict[str, object] = dict(raw)
            for col in ("p", "q_BH", "q_BY"):
                try:
                    value = float(str(raw[col]).strip())
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"Wiersz {row_number}: niepoprawna wartość {col}={raw[col]!r}") from exc
                if not 0 <= value <= 1:
                    raise ValueError(f"Wiersz {row_number}: {col} poza [0, 1]: {value}")
                row[col] = value
            row["efekt"] = None if not str(raw["efekt"]).strip() else float(raw["efekt"])
            for col in ("istotne_5pct", "po_BH", "po_BY"):
                row[col] = _as_bool(str(raw[col]), col, row_number)
            row["hipoteza"] = str(raw["hipoteza"]).strip()
            row["pytanie"] = str(raw["pytanie"]).strip()
            rows.append(row)

    if not rows:
        raise ValueError("Rejestr nie zawiera testów")
    return rows


def _p(value: float) -> str:
    return "<0,001" if value < 0.001 else f"{value:.3f}".replace(".", ",")


def _effect(value: object) -> str:
    return "—" if value is None else f"{float(value):+.3f}".replace(".", ",").replace("-", "−")


def _hypothesis_order(label: str) -> tuple[int, str]:
    if len(label) > 1 and label[0] == "H" and label[1:].isdigit():
        return int(label[1:]), label
    return 99, label


def registry_csv_matches(actual: str, expected: str) -> bool:
    """Compare generated registry CSV text while ignoring Windows newline style."""
    return actual.replace("\r\n", "\n") == expected.replace("\r\n", "\n")


def render_summary(rows: Iterable[dict[str, object]]) -> str:
    rows = list(rows)
    h8 = [row for row in rows if row["pytanie"] == H8_PRIMARY]
    if len(h8) != 1:
        raise ValueError(f"Oczekiwano jednego testu głównego H8, znaleziono {len(h8)}")
    primary = h8[0]

    raw_sig = sum(bool(row["istotne_5pct"]) for row in rows)
    bh_sig = sum(bool(row["po_BH"]) for row in rows)
    by_sig = sum(bool(row["po_BY"]) for row in rows)
    groups: dict[str, list[dict[str, object]]] = defaultdict(list)
    for row in rows:
        groups[str(row["hipoteza"])].append(row)

    lines = [
        "# Syntetyczny stan dowodów",
        "",
        "Źródło: `rejestr_testow.csv` (testy główne). Wygenerowano poleceniem `python -m src.summary.evidence_summary`.",
        "",
        "## Cały rejestr",
        "",
        f"- Testów: **{len(rows)}**.",
        f"- Surowe `p < 0,05`: **{raw_sig}**.",
        f"- Po korekcie Benjamini–Hochberga (`q_BH < 0,05`): **{bh_sig}**.",
        f"- Po korekcie Benjamini–Yekutieli (`q_BY < 0,05`): **{by_sig}**.",
        "",
        "Korekty BH i BY obejmują cały rejestr testów głównych. Testy są zależne; BY kontroluje FDR przy dowolnej zależności.",
        "Wartości Romano–Wolfa z analiz szczegółowych dotyczą osobnych rodzin porównań i nie są tym samym co `q_BH` ani `q_BY`.",
        "",
        "## Wyniki według hipotezy",
        "",
        "| Hipoteza | Testy | Surowe `p < 0,05` | BH `q < 0,05` | BY `q < 0,05` |",
        "|---|---:|---:|---:|---:|",
    ]
    for hypothesis in sorted(groups, key=_hypothesis_order):
        group = groups[hypothesis]
        lines.append(
            f"| {hypothesis} | {len(group)} | "
            f"{sum(bool(row['istotne_5pct']) for row in group)} | "
            f"{sum(bool(row['po_BH']) for row in group)} | "
            f"{sum(bool(row['po_BY']) for row in group)} |"
        )

    h8_bh = [str(row["pytanie"]) for row in groups.get("H8", []) if bool(row["po_BH"])]
    if h8_bh and not bool(primary["po_BH"]):
        names = ", ".join(f"`{name}`" for name in h8_bh)
        lines.extend([
            "",
            f"Globalne BH przechodzą w grupie H8 testy: {names}. "
            "Nie ma wśród nich testu głównego H8 pokazanego niżej.",
        ])

    lines.extend([
        "",
        "## Główny test H8",
        "",
        "| Porównanie | Efekt z rejestru | Surowe p | Globalne q BH | Globalne q BY |",
        "|---|---:|---:|---:|---:|",
        f"| {H8_PRIMARY} | {_effect(primary['efekt'])} | {_p(float(primary['p']))} | "
        f"{_p(float(primary['q_BH']))} | {_p(float(primary['q_BY']))} |",
        "",
        "Wniosek dla H8: wynik jest istotny bez korekty, ale nie przechodzi korekty obejmującej wszystkie testy główne w rejestrze.",
        "Wartość efektu jest podana dokładnie w jednostce zapisanej w rejestrze; dla głównego H8 oznacza zmianę łącznej straty FZ0 w procentach.",
        "",
    ])
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--check", action="store_true", help="odtwórz rejestr ze źródeł i sprawdź raport bez zapisu")
    parser.add_argument("--skip-source-check", action="store_true", help="sprawdź tylko raport względem zapisanego CSV")
    args = parser.parse_args(argv)

    try:
        content = render_summary(load_registry(args.registry))
    except (OSError, ValueError) as exc:
        print(f"Błąd kontroli rejestru: {exc}", file=sys.stderr)
        return 2

    if args.check:
        if not args.skip_source_check:
            try:
                from src.summary.test_registry import build_primary_registry

                expected_csv = build_primary_registry().round(5).to_csv(index=False)
                actual_csv = args.registry.read_text(encoding="utf-8-sig")
            except (OSError, ValueError, KeyError, IndexError, StopIteration) as exc:
                print(f"Nie udało się odtworzyć rejestru ze źródeł: {exc}", file=sys.stderr)
                return 2
            if not registry_csv_matches(actual_csv, expected_csv):
                print(
                    "Rejestr testów jest niezgodny z aktualnymi plikami wynikowymi. "
                    "Uruchom `python -m src.summary.test_registry`, potem odśwież syntezę.",
                    file=sys.stderr,
                )
                return 1
        try:
            existing = args.output.read_text(encoding="utf-8")
        except OSError as exc:
            print(f"Nie można odczytać raportu {args.output}: {exc}", file=sys.stderr)
            return 2
        if existing != content:
            print(f"Raport jest nieaktualny: {args.output}. Uruchom bez --check, aby go odświeżyć.", file=sys.stderr)
            return 1
        print(f"Raport zgodny z rejestrem: {args.output}")
        return 0

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(content, encoding="utf-8", newline="\n")
    print(f"Zapisano {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
