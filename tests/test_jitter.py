import unittest

from blinkut.common.jitter import jitter, jitter_up


class Jitter(unittest.TestCase):
    def test_caches_spread_both_ways_within_20_percent(self):
        made = [jitter(15_000) for _ in range(5_000)]
        self.assertTrue(all(12_000 <= t <= 18_000 for t in made))
        self.assertLess(min(made), 13_000)  # actually spread, not constant
        self.assertGreater(max(made), 17_000)

    def test_guard_markers_only_get_longer(self):
        made = [jitter_up(86_400) for _ in range(5_000)]
        self.assertTrue(all(86_400 <= t <= 103_680 for t in made))

    def test_never_zero(self):  # Redis rejects ex/px of 0
        self.assertEqual(jitter(0.1), 1)
        self.assertEqual(jitter_up(0), 1)


if __name__ == "__main__":
    unittest.main()
