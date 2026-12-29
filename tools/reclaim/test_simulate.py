"""Tests for simulate.py: cases whose answer follows from arithmetic.

    python3 -m unittest discover -s tools/reclaim
"""

import unittest

from simulate import DAY, run


def mix(*parts):
    return [(share, days * DAY) for share, days in parts]


HALF = mix((0.5, 1), (0.5, 7))


class Arithmetic(unittest.TestCase):
    def test_without_copying_a_file_waits_for_its_last_object(self):
        result = run(HALF, trigger=None, seed=1)
        self.assertAlmostEqual(result["dead_mean"], 3 / 7, delta=0.01)
        self.assertEqual(result["copied_per_written"], 0)

    def test_one_retention_wastes_almost_nothing(self):
        # A file waits less than an hour for the next pass, out of 24 hours.
        result = run(mix((1, 1)), trigger=2 / 3, seed=1)
        self.assertLess(result["dead_mean"], 0.05)
        self.assertLess(result["copied_per_written"], 0.01)

    def test_live_rest_is_copied_once_above_the_trigger(self):
        result = run(mix((0.9, 1), (0.1, 7)), trigger=2 / 3, seed=1)
        self.assertAlmostEqual(result["copied_per_written"], 0.1, delta=0.01)
        self.assertLess(result["dead_mean"], 0.05)

    def test_nothing_is_copied_below_the_trigger(self):
        result = run(mix((0.3, 1), (0.7, 7)), trigger=2 / 3, seed=1)
        self.assertEqual(result["copied_per_written"], 0)
        self.assertAlmostEqual(result["dead_mean"], 1 - (0.3 + 4.9) / 7, delta=0.01)

    def test_copied_file_can_be_copied_again(self):
        # 70% dead after day 1, then 80% of each copy after day 2: 0.3 + 0.06.
        result = run(mix((0.7, 1), (0.24, 2), (0.06, 7)), trigger=0.6, seed=1)
        self.assertAlmostEqual(result["copied_per_written"], 0.36, delta=0.02)

    def test_live_bytes_are_the_average_retention(self):
        for trigger in (None, 0.5, 2 / 3):
            result = run(HALF, trigger=trigger, seed=1)
            self.assertAlmostEqual(result["live_mean_tib"], 4, delta=0.05)


class DiskSize(unittest.TestCase):
    def test_full_disk_lowers_the_trigger(self):
        # Without copying the files take 7 TiB, which is 87% of 8 TiB.
        roomy = run(HALF, trigger=2 / 3, seed=1, disk_tib=100)
        tight = run(HALF, trigger=2 / 3, seed=1, disk_tib=8)
        self.assertLess(roomy["copied_per_written"], 0.01)
        self.assertGreater(tight["copied_per_written"], 0.05)
        self.assertLess(tight["full_max"], 0.78)
        self.assertFalse(tight["ran_out"])

    def test_higher_minimum_copies_less_and_keeps_more_dead_bytes(self):
        parts = mix(*((1 / 8, kept) for kept in (1 / 24, 3 / 24, 6 / 24, 12 / 24, 1, 2, 4, 7)))
        low, high = (
            run(parts, trigger=2 / 3, seed=1, disk_tib=2.5, full_trigger=t) for t in (0.2, 1 / 3)
        )
        self.assertLess(high["copied_per_written"], low["copied_per_written"])
        self.assertGreater(high["dead_mean"], low["dead_mean"])

    def test_nothing_is_reclaimed_until_the_disk_is_full_enough(self):
        # One day of objects needs 1 TiB, and the files of 28 days need 28 TiB.
        parts = mix((1, 1))
        never = run(parts, trigger=2 / 3, seed=1, disk_tib=40, start_at=0.75)
        self.assertAlmostEqual(never["full_max"], 28 / 40, delta=0.01)
        # On 10 TiB, a pass is due at 7.5 TiB. It leaves 1 TiB, so the next is 6.5 days later. The
        # last one is on day 27.
        late = run(parts, trigger=2 / 3, seed=1, disk_tib=10, start_at=0.75)
        self.assertAlmostEqual(late["full_max"], 0.75, delta=0.01)
        self.assertEqual(late["copied_per_written"], 0)

    def test_long_measurement_covers_whole_cycles_of_filling_and_cleaning(self):
        # The disk fills from the 1 TiB that is live to 7.5 of 10 TiB, again and again.
        parts = mix((1, 1))
        result = run(parts, 2 / 3, seed=1, disk_tib=10, start_at=0.75, days=84, measured_days=56)
        self.assertAlmostEqual(result["full_mean"], (0.1 + 0.75) / 2, delta=0.03)

    def test_too_small_disk_runs_out(self):
        self.assertTrue(run(HALF, trigger=2 / 3, seed=1, disk_tib=3.5)["ran_out"])


class Repeatable(unittest.TestCase):
    def test_seed_decides_the_result(self):
        parts = mix((0.6, 1), (0.4, 7))
        first, again, other = (run(parts, trigger=2 / 3, seed=s) for s in (1, 1, 2))
        self.assertEqual(first, again)
        self.assertNotEqual(first, other)


if __name__ == "__main__":
    unittest.main()
