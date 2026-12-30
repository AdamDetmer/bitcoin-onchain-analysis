from __future__ import annotations

import csv
import io
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from src.summary.evidence_summary import H8_PRIMARY, load_registry, main, render_summary


class EvidenceSummaryTests(unittest.TestCase):
    def test_summary_separates_raw_significance_from_global_adjustment(self) -> None:
        rows = [
            {
                "hipoteza": "H8", "pytanie": H8_PRIMARY, "efekt": -2.02146,
                "p": 0.00586, "q_BH": 0.06205, "q_BY": 0.31672,
                "istotne_5pct": True, "po_BH": False, "po_BY": False,
            },
            {
                "hipoteza": "H3", "pytanie": "CPI vs placebo", "efekt": "",
                "p": 0.00001, "q_BH": 0.00003, "q_BY": 0.0001,
                "istotne_5pct": True, "po_BH": True, "po_BY": True,
            },
            {
                "hipoteza": "H1", "pytanie": "Ton postów", "efekt": -0.61,
                "p": 0.10, "q_BH": 0.15, "q_BY": 0.30,
                "istotne_5pct": False, "po_BH": False, "po_BY": False,
            },
        ]

        report = render_summary(rows)

        self.assertIn("Testów: **3**", report)
        self.assertIn("Surowe `p < 0,05`: **2**", report)
        self.assertIn("Po korekcie Benjamini–Hochberga (`q_BH < 0,05`): **1**.", report)
        self.assertIn("Po korekcie Benjamini–Yekutieli (`q_BY < 0,05`): **1**.", report)
        self.assertIn("| −2,021 | 0,006 | 0,062 | 0,317 |", report)
        self.assertIn("nie przechodzi korekty obejmującej wszystkie testy główne", report)

    def test_load_registry_rejects_invalid_probability(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "registry.csv"
            with path.open("w", encoding="utf-8", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=[
                    "hipoteza", "pytanie", "efekt", "p", "q_BH", "q_BY",
                    "istotne_5pct", "po_BH", "po_BY",
                ])
                writer.writeheader()
                writer.writerow({
                    "hipoteza": "H8", "pytanie": H8_PRIMARY, "efekt": -2,
                    "p": 1.2, "q_BH": 0.1, "q_BY": 0.2,
                    "istotne_5pct": "True", "po_BH": "False", "po_BY": "False",
                })

            with self.assertRaisesRegex(ValueError, "poza \\[0, 1\\]"):
                load_registry(path)

    def test_check_mode_detects_stale_report_and_accepts_regenerated_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            registry = Path(tmp) / "registry.csv"
            output = Path(tmp) / "summary.md"
            with registry.open("w", encoding="utf-8", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=[
                    "hipoteza", "pytanie", "efekt", "p", "q_BH", "q_BY",
                    "istotne_5pct", "po_BH", "po_BY",
                ])
                writer.writeheader()
                writer.writerow({
                    "hipoteza": "H8", "pytanie": H8_PRIMARY, "efekt": -2,
                    "p": 0.006, "q_BH": 0.06, "q_BY": 0.3,
                    "istotne_5pct": "True", "po_BH": "False", "po_BY": "False",
                })

            output.write_text("stary raport\n", encoding="utf-8")
            check_args = ["--registry", str(registry), "--output", str(output), "--check"]
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                self.assertEqual(main(check_args), 1)  # raport jest nieaktualny
                self.assertEqual(main(check_args[:-1]), 0)
                self.assertEqual(main(check_args), 0)


if __name__ == "__main__":
    unittest.main()
