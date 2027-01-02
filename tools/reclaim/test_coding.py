"""Tests for coding.py: cases whose answer follows from arithmetic.

    python3 -m unittest discover -s tools/reclaim
"""

import unittest

import simulate
from coding import CODED, COPIES, HOUR, run

DAY = 24 * HOUR
HALF_3_HOURS = [(0.5, HOUR), (0.5, 3 * HOUR)]


def saving(parts, age, compared_with_control):
    coded = run(parts, age, CODED, seed=1)["space_mean_tib"]
    other = run(parts, age if compared_with_control else None, COPIES, seed=1)["space_mean_tib"]
    return 1 - coded / other


class Arithmetic(unittest.TestCase):
    def test_without_conversion_it_is_three_times_the_older_simulation(self):
        for parts in ([(1, DAY)], [(0.5, DAY), (0.5, 7 * DAY)], [(0.9, DAY), (0.1, 7 * DAY)]):
            old = simulate.run(parts, trigger=2 / 3, seed=1)
            new = run(parts, None, COPIES, seed=1, interval=HOUR)
            space = 3 * old["live_mean_tib"] / (1 - old["dead_mean"])
            self.assertAlmostEqual(new["space_mean_tib"] / space, 1, delta=0.01)
            self.assertAlmostEqual(new["written"], 3 * (1 + old["copied_per_written"]), delta=0.02)

    def test_one_retention(self):
        # 1 hour at 3x and 23 hours at 1.5x, instead of 24 hours at 3x.
        want = 1 - (1 * 3 + 23 * 1.5) / (24 * 3)
        self.assertAlmostEqual(saving([(1, DAY)], HOUR, False), want, delta=0.02)
        self.assertAlmostEqual(saving([(1, DAY)], HOUR, True), want, delta=0.02)

    def test_dropping_dead_objects_is_not_a_saving_of_coding(self):
        # Passes are 1/6 hour apart. An event waits half of that on average for a pass, and the old
        # form of a rewritten file stays for one pass more. Never rewritten: half dead is below 2/3,
        # so the file stays whole for 3 hours.
        whole = (1 + 1.5 / 6) * 3
        never, control, coded = (3 + 0.5 / 6) * 3, whole + 0.5 * 2 * 3, whole + 0.5 * 2 * 1.5
        self.assertAlmostEqual(saving(HALF_3_HOURS, HOUR, False), 1 - coded / never, delta=0.01)
        self.assertAlmostEqual(saving(HALF_3_HOURS, HOUR, True), 1 - coded / control, delta=0.01)

    def test_bytes_written(self):
        # Three copies, and then 1.5 times the half that is still alive.
        result = run(HALF_3_HOURS, HOUR, CODED, seed=1)
        self.assertAlmostEqual(result["written"], 3 + 0.75, delta=0.02)
        self.assertAlmostEqual(result["written_converting"], 0.75, delta=0.02)

    def test_nothing_is_converted_if_all_objects_die_first(self):
        result = run([(1, HOUR)], 6 * HOUR, CODED, seed=1)
        self.assertEqual(result["written_converting"], 0)
        self.assertEqual(result["written"], 3)

    def test_copied_objects_keep_their_age(self):
        # 80% die after 5 hours and the rest is copied then. It is converted 6 hours after it was
        # written, and not 6 hours after the copy, which would take 9% more space.
        # Objects copied out of almost dead files share files with fresh ones, and add 3.5%.
        result = run([(0.8, 5 * HOUR), (0.2, 12 * HOUR)], 6 * HOUR, CODED, seed=1, interval=60)
        want = (5 * 3 + 0.2 * 1 * 3 + 0.2 * 6 * 1.5) / 24
        self.assertAlmostEqual(result["space_mean_tib"] / want, 1, delta=0.05)

    def test_both_forms_exist_until_the_next_pass(self):
        slow = run([(1, DAY)], 6 * HOUR, CODED, seed=1, interval=HOUR)
        fast = run([(1, DAY)], 6 * HOUR, CODED, seed=1, interval=HOUR / 6)
        # One more hour at 3x for the files of one hour, less the same for 10 minutes.
        self.assertGreater(slow["space_mean_tib"] - fast["space_mean_tib"], 3 / 24 * 0.8)
        self.assertGreater(slow["space_max_tib"], slow["space_mean_tib"])

    def test_live_bytes_are_the_average_retention(self):
        for form in (COPIES, CODED):
            live = run([(0.5, DAY), (0.5, 7 * DAY)], HOUR, form, seed=1)["live_mean_tib"]
            self.assertAlmostEqual(live, 4, delta=0.05)


class Repeatable(unittest.TestCase):
    def test_seed_decides_the_result(self):
        first, again, other = (run(HALF_3_HOURS, HOUR, CODED, seed=s) for s in (1, 1, 2))
        self.assertEqual(first, again)
        self.assertNotEqual(first, other)


if __name__ == "__main__":
    unittest.main()
