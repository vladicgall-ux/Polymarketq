import unittest

from app.calibration import learning_report
from app.engine import Engine


class EventAnalysisTests(unittest.TestCase):
    def test_identical_data_does_not_confirm_entry(self):
        previous = ("btc-window", "up", 100, ("first snapshot",))
        self.assertFalse(Engine.confirmed(previous, "btc-window", "up", 101, ("first snapshot",)))
        self.assertTrue(Engine.confirmed(previous, "btc-window", "up", 101, ("new snapshot",)))
        self.assertFalse(Engine.confirmed(previous, "next-window", "up", 101, ("new snapshot",)))

    def test_model_uses_later_windows_for_validation(self):
        rows = [dict(asset="BTC", bucket=150, end_ts=i, p_up=0.6, outcome_up=int(i < 80))
                for i in reversed(range(100))]
        rows.append(dict(asset="BTC", bucket=60, end_ts=99, p_up=0.1, outcome_up=0))
        report = learning_report(rows)
        self.assertIn("обучение 80 · проверка 20", report)
        self.assertIn("базовый 0.3600 · обучаемый 0.8464", report)
