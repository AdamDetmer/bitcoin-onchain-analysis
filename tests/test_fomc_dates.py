"""Planowe decyzje Fed: lista wyjątków zamiast reguły odstępu dni (błąd z 31.12.2026)."""
import unittest

import pandas as pd

from src.text.fomc import mark_unscheduled

PLANOWE_2019 = ["01-30", "03-20", "05-01", "06-19", "07-31", "09-18", "10-30", "12-11"]


class FomcDates(unittest.TestCase):
    def frame(self, days: list[str]) -> pd.DataFrame:
        return pd.DataFrame({"date": pd.to_datetime([f"2019-{d}" for d in days])})

    def test_decision_soon_after_technical_statement_stays_planned(self):
        r = mark_unscheduled(self.frame(sorted(PLANOWE_2019 + ["10-11"]))).set_index("date")["unscheduled"]
        self.assertTrue(r["2019-10-11"])
        self.assertFalse(r["2019-10-30"])
        self.assertEqual(int((~r).sum()), 8)

    def test_unknown_extra_statement_is_reported(self):
        with self.assertRaises(ValueError):
            mark_unscheduled(self.frame(sorted(PLANOWE_2019 + ["11-15"])))


if __name__ == "__main__":
    unittest.main()
