"""Paced backlog checks for the actual stream topology."""
import unittest

from summarize import load_kept


class PacedLoadTests(unittest.TestCase):
    def test_rejects_impossible_explicit_stream_counts(self):
        for mode, operation, count in (("mixed", "SmallPut", 125),
                                       ("memory", "Batch", 1),
                                       ("mixed", "Read", True)):
            with self.subTest(mode=mode, operation=operation, count=count):
                row = {"offered": 1000, "outstanding_half": 0, "outstanding_end": 125,
                       "arrival_p99_us": 500, "streams": count}
                with self.assertRaisesRegex(ValueError, "invalid stream count"):
                    load_kept({"mode": mode, "settings": {"RATE": 10},
                               "classes": {operation: row}})

    def test_short_memory_run_counts_one_just_arrived_batch_per_stream(self):
        for calls_per_stream in (1, 32):
            batch = {"offered": 16 * calls_per_stream, "outstanding_end": 16,
                     "outstanding_half": 0 if calls_per_stream == 1 else 16,
                     "arrival_p99_us": 500}
            record = {"mode": "memory", "settings": {"RATE": 10},
                      "classes": {"Batch": batch}}
            self.assertTrue(load_kept(record))
            batch["streams"] = 16
            self.assertTrue(load_kept(record))
            batch["outstanding_end"] = 17
            self.assertFalse(load_kept(record))

    def test_single_stream_and_long_trace_keep_their_existing_limits(self):
        for mode, offered in (("mixed", 79), ("memory", 160_000)):
            limit = max(2, offered // 100)
            batch = {"offered": offered, "outstanding_half": 0, "outstanding_end": limit,
                     "arrival_p99_us": 500}
            record = {"mode": mode, "settings": {"RATE": 10}, "classes": {"Batch": batch}}
            self.assertTrue(load_kept(record))
            batch["outstanding_end"] += 1
            self.assertFalse(load_kept(record))

    def test_rejects_invalid_p99_and_backlog(self):
        for rate in (10, 0):
            for field, value in (("arrival_p99_us", 0), ("arrival_p99_us", -1),
                                 ("arrival_p99_us", float("nan")), ("arrival_p99_us", float("inf")),
                                 ("outstanding_half", -1), ("outstanding_end", -1)):
                batch = {"offered": 160, "outstanding_half": 0, "outstanding_end": 16,
                         "arrival_p99_us": 500}
                batch[field] = value
                record = {"mode": "memory", "settings": {"RATE": rate},
                          "classes": {"Batch": batch}}
                with self.assertRaises(ValueError):
                    load_kept(record)

    def test_unpaced_record_still_validates_every_class(self):
        good = {"offered": 160, "outstanding_half": 0, "outstanding_end": 16,
                "arrival_p99_us": 500}
        # RATE zero disables the backlog criterion, not the counter checks, and
        # an earlier backlog failure must not hide a later invalid class.
        self.assertTrue(load_kept({"mode": "memory", "settings": {"RATE": 0},
                                   "classes": {"Batch": dict(good, outstanding_end=10_000)}}))
        with self.assertRaises(ValueError):
            load_kept({"mode": "memory", "settings": {"RATE": 0},
                       "classes": {"Batch": good, "Read": dict(good, arrival_p99_us=0)}})
        with self.assertRaises(ValueError):
            load_kept({"mode": "memory", "settings": {"RATE": 10},
                       "classes": {"Batch": dict(good, outstanding_end=10_000),
                                   "Read": dict(good, arrival_p99_us=0)}})


if __name__ == "__main__":
    unittest.main()
