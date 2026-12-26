import time
import unittest
import uuid
from datetime import datetime, timezone

from blinkut.common import ids


class Uuid7(unittest.TestCase):
    def test_layout(self):
        before = time.time_ns() // 1_000_000
        value = ids.uuid7()
        self.assertEqual(value.version, 7)
        self.assertEqual(value.variant, uuid.RFC_4122)
        # The first 48 bits are the time in ms: never behind the clock. Through a burst
        # (more than one id a millisecond) the uuid6 backport moves it ahead instead, to
        # stay increasing, so it may lead the clock afterwards (see blinkut/common/ids.py).
        self.assertGreaterEqual(value.int >> 80, before)

    def test_later_ids_sort_later(self):
        first = ids.new_id("ord_")
        time.sleep(0.002)
        self.assertLess(first, ids.new_id("ord_"))  # as text too: what the indexes compare

    def test_ids_in_a_burst_are_unique_and_increasing(self):
        made = [ids.uuid7() for _ in range(10_000)]  # many share a millisecond
        self.assertEqual(made, sorted(set(made)))

    def test_created_at_reads_the_time_back(self):
        before = datetime.now(timezone.utc).replace(microsecond=0)
        made = ids.new_id("ord_")
        self.assertGreaterEqual(ids.created_at(made), before)  # ahead of the clock only after a burst
        self.assertEqual(ids.created_at(made), ids.created_at(uuid.UUID(made[4:])))

    def test_prefixed_id_keeps_the_whole_value(self):
        made = ids.new_id("usr_")
        self.assertTrue(made.startswith("usr_"))
        self.assertEqual(uuid.UUID(made[4:]).version, 7)


if __name__ == "__main__":
    unittest.main()
