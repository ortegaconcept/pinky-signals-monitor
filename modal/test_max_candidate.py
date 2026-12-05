import unittest

from max_candidate_strategy import M5_SECONDS, make_alert_payload, m30_trend, scan_setups, simulate_event


def synthetic_bars(count=440):
    bars = []
    for index in range(count):
        close = 100.0 + index * 0.02
        bars.append({
            "epoch": index * M5_SECONDS,
            "open": close - 0.01,
            "high": close + 0.06,
            "low": close - 0.06,
            "close": close,
        })
    if count > 425:
        # Closed M5 sell-side sweep in a rising M30 trend.
        index = 420
        reference = min(row["low"] for row in bars[index - 12:index])
        bars[index] = {"epoch": index * M5_SECONDS, "open": reference + 0.10, "high": reference + 0.20, "low": reference - 0.60, "close": reference + 0.08}
        # Three later candles form a bearish FVG (the opposing gap for a buy).
        bars[index + 1] = {"epoch": (index + 1) * M5_SECONDS, "open": reference + 1.25, "high": reference + 1.50, "low": reference + 1.20, "close": reference + 1.40}
        bars[index + 2] = {"epoch": (index + 2) * M5_SECONDS, "open": reference + 1.00, "high": reference + 1.10, "low": reference + 0.90, "close": reference + 1.00}
        bars[index + 3] = {"epoch": (index + 3) * M5_SECONDS, "open": reference + 0.70, "high": reference + 0.80, "low": reference + 0.60, "close": reference + 0.70}
        # The following completed candle closes through the far edge, inverting it.
        bars[index + 4] = {"epoch": (index + 4) * M5_SECONDS, "open": reference + 1.30, "high": reference + 1.60, "low": reference + 1.25, "close": reference + 1.40}
    return bars


class CandidateStrategyTest(unittest.TestCase):
    def test_m30_uses_only_completed_bars(self):
        bars = synthetic_bars(420)
        known_at, trend = m30_trend(bars)
        self.assertTrue(known_at)
        self.assertTrue(all(row["direction"] == 0 for row in trend[:49]))
        self.assertEqual(trend[49]["direction"], 1)

    def test_sweep_ifvg_alert_is_known_at_confirmation_close(self):
        events, diagnostics = scan_setups(synthetic_bars(), "R_10", "Volatility 10 Index", 0.01)
        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual(event["direction"], "buy")
        self.assertEqual(event["alert_epoch"], event["confirmation_epoch"] + M5_SECONDS)
        self.assertEqual(event["fvg_epoch"], event["sweep_epoch"] + 3 * M5_SECONDS)
        payload = make_alert_payload(event, "market_next_open")
        self.assertIn("stop", payload)
        self.assertIn("target_1_5R_reference", payload)
        self.assertEqual(diagnostics["sweeps_with_ifvg"], 1)

    def test_market_fill_hits_1_5r_target(self):
        event = {
            "direction": "buy", "bar_index": 0, "stop": 98.0,
            "trigger_close": 100.0, "atr_at_confirmation": 1.0,
            "alert_epoch": 300, "dedupe_key": "fixture",
        }
        bars = [
            {"epoch": 0, "open": 99.0, "high": 100.0, "low": 98.5, "close": 100.0},
            {"epoch": 300, "open": 100.0, "high": 104.0, "low": 99.5, "close": 103.0},
        ]
        trade = simulate_event(event, bars, "market_next_open", 0.0, 0.01)
        self.assertEqual(trade["outcome"], "target")
        self.assertAlmostEqual(trade["gross_r"], 1.5)
        self.assertEqual(trade["reason"], "filled_next_m5_open")

    def test_tick_order_resolves_double_touch_and_fallback_is_stop_first(self):
        event = {
            "direction": "buy", "bar_index": 0, "stop": 98.0,
            "trigger_close": 100.0, "atr_at_confirmation": 1.0,
            "alert_epoch": 300, "dedupe_key": "fixture",
        }
        bars = [
            {"epoch": 0, "open": 99.0, "high": 100.0, "low": 98.5, "close": 100.0},
            {"epoch": 300, "open": 100.0, "high": 104.0, "low": 97.0, "close": 101.0},
        ]
        target_first = simulate_event(event, bars, "market_next_open", 0.0, 0.01, ticks_by_epoch={300: [100.0, 103.0, 98.0]})
        stop_first = simulate_event(event, bars, "market_next_open", 0.0, 0.01, ticks_by_epoch={300: [100.0, 98.0, 103.0]})
        no_ticks = simulate_event(event, bars, "market_next_open", 0.0, 0.01)
        self.assertEqual(target_first["outcome"], "target")
        self.assertEqual(target_first["ambiguous_resolution"], "ticks")
        self.assertEqual(stop_first["outcome"], "stop")
        self.assertEqual(no_ticks["outcome"], "stop")
        self.assertEqual(no_ticks["ambiguous_resolution"], "stop_first_or_no_target")


if __name__ == "__main__":
    unittest.main()
