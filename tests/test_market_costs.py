import unittest

from app.chainlink_feed import ChainlinkFeed
from app.execution import simulate_buy
from app.market_data import market_fee


class MarketCostTests(unittest.TestCase):
    def test_fee_paid_for_each_fill_within_stake(self):
        fill = simulate_buy([(0.40, 100), (0.50, 100)], 92.45, 99, 0, (0.05, 1))
        self.assertAlmostEqual(fill["shares"], 200)
        self.assertAlmostEqual(fill["fee"], 2.45)
        self.assertAlmostEqual(fill["entry"], 0.45)
        self.assertAlmostEqual(fill["break_even"], 92.45 / 200)
        self.assertIsNone(simulate_buy([(0.40, 100)], 42, 0, 0, (0.05, 1)))

    def test_gamma_schedule_and_missing_metadata(self):
        self.assertEqual(market_fee({"feesEnabled": False}), (0.0, 1.0))
        self.assertEqual(market_fee({"feesEnabled": True, "feeSchedule": {"rate": "0.05", "exponent": 1}}),
                         (0.05, 1.0))
        self.assertIsNone(market_fee({"feesEnabled": True}))

    def test_chainlink_uses_fresh_tick_and_near_boundary_open(self):
        epoch = 1_800_000_000
        feed = ChainlinkFeed({}, "test")
        feed.ingest({"channel": "price.crypto", "payload": {"source": "chainlink", "symbol": "btcusd", "data": [
            {"timestamp": epoch * 1000 + 1000, "value": "100"},
            {"timestamp": epoch * 1000 + 500, "value": "99"},
            {"timestamp": (epoch + 60) * 1000, "full_accuracy_value": "101.125"},
        ]}})
        self.assertEqual(feed.prices("BTC", epoch, epoch + 61), (99, 101.125))
        self.assertIsNone(feed.prices("BTC", epoch, epoch + 66))
        self.assertIsNone(feed.prices("ETH", epoch, epoch + 61))
        self.assertIsNone(feed.prices("BTC", epoch + 300, epoch + 61))
