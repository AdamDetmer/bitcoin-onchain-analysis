"""Kontrola liczb w tekstach: zaokrąglenia, progi, dokładna pozycja liczby i adresy w notebookach.

    python -m unittest tests.test_number_check
"""
import json
import tempfile
import unittest
from pathlib import Path

from src.summary.number_check import agrees, check_row, text_area, unmapped
from src.summary.number_sources import SEP, notebook_index, numbers


class Agreement(unittest.TestCase):
    def test_rounding_follows_the_text(self):
        self.assertTrue(agrees("−2,0", -2.0215))
        self.assertTrue(agrees("−2,02", -2.0215))
        self.assertFalse(agrees("−2,1", -2.0215))
        self.assertFalse(agrees("0,006", 0.0071))

    def test_sign(self):
        self.assertTrue(agrees("1,6", -1.62))            # „niższa o 1,6%”
        self.assertFalse(agrees("+1,6", -1.62))
        self.assertFalse(agrees("−1,6", 1.62))

    def test_table_precision(self):
        self.assertFalse(agrees("0,3", 0.35 + 0.004))
        self.assertTrue(agrees("0,3", 0.35 + 0.004, half=0.005))

    def test_thresholds(self):
        self.assertTrue(agrees("0,001", 0.0002, before="<"))
        self.assertFalse(agrees("0,001", 0.002, before="<"))
        self.assertTrue(agrees("0,14", 0.2, before=">"))
        self.assertFalse(agrees("0,14", 0.1, before=">"))


class Numbers(unittest.TestCase):
    def test_polish_and_scientific_notation(self):
        self.assertEqual([v for v, _ in numbers("−1,6% (p 0,011)")], [-1.6, 0.011])
        self.assertEqual([v for v, _ in numbers("2.17e-05")], [2.17e-05])
        self.assertEqual([v for v, _ in numbers("16–58 z 2 219")], [16.0, 58.0, 2219.0])


class Rows(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "t.md").write_text("Strata spada o 2,0% (p = 0,006), a w innym teście o 1,5%.", encoding="utf-8")
        (self.root / "w.json").write_text(json.dumps({"a": {"zmiana": -2.02, "p": 0.0059}}), encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def row(self, **changes):
        return {"text_file": "t.md", "sentence_fragment": "o 2,0% (p = 0,006)", "number": "2,0", "position": "1", "result_file": "w.json",
                "address": "/a/zmiana", "operation": "json", "scale": "1", **changes}

    def status(self, **changes):
        return check_row(self.root, self.row(**changes))["status"]

    def test_status(self):
        self.assertEqual(self.status(), "zgodne")
        self.assertEqual(self.status(number="0,006", position="2", address="/a/p"), "zgodne")
        self.assertEqual(self.status(address="/a/p"), "niezgodne")
        self.assertEqual(self.status(position="2"), "niezgodne")                        # ta sama liczba, zła pozycja
        self.assertEqual(self.status(sentence_fragment="nie ma takiego 2,0"), "niezgodne")
        self.assertEqual(self.status(address="/a/nie_ma"), "bez źródła")

    def test_unmapped_number_is_listed(self):
        missing, _ = unmapped(self.root, [check_row(self.root, self.row())])
        self.assertEqual([m[2] for m in missing], ["0,006", "1,5%"])


class Notebook(unittest.TestCase):
    def test_address_does_not_depend_on_cell_number(self):
        table = "<table><thead><tr><th></th><th>po ETF</th></tr></thead><tbody><tr><th>H8</th><td>-2.02% (p 0.006)</td></tr></tbody></table>"
        cells = [{"cell_type": "markdown", "source": ["## 1. Wynik"]},
                 {"cell_type": "code", "source": [], "outputs": [{"output_type": "display_data", "data": {"text/html": [table]}}]}]
        with tempfile.TemporaryDirectory() as tmp:
            for name, extra in (("a.ipynb", []), ("b.ipynb", [{"cell_type": "code", "source": [], "outputs": []}])):
                path = Path(tmp) / name
                path.write_text(json.dumps({"cells": extra + cells}), encoding="utf-8")
                index = notebook_index(path)
                self.assertEqual(index[SEP.join(["1. Wynik", "tabela 1", "H8", "po ETF", "1"])][0], -2.02)
                self.assertEqual(index[SEP.join(["1. Wynik", "tabela 1", "H8", "po ETF", "2"])][0], 0.006)


class Area(unittest.TestCase):
    def test_python_file_is_checked_only_inside_text(self):
        text = '"""opis 1,5%"""\nTEXT = """wynik 2,0%"""\nX = 3.5\n'
        start, end = text_area("src/x/conclusions.py", text)
        self.assertIn("2,0%", text[start:end])
        self.assertNotIn("1,5%", text[start:end])
        self.assertNotIn("3.5", text[start:end])


if __name__ == "__main__":
    unittest.main()
