"""Exercise the prefix-cut and ordered writer analyzers on tracked inputs."""
import csv
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import analyze

HERE = Path(__file__).resolve().parent
SUMMARY = json.loads((HERE / "summary.json").read_text())


def rewrite_prefix(directory, mutate):
    with (HERE / "prefix.csv").open() as source:
        rows = list(csv.DictReader(source))
    fields = list(rows[0])
    mutate(rows)
    path = directory / "prefix.csv"
    with path.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return path


class PrefixTrials(unittest.TestCase):
    """F31: producer order, positive arrival p99 and nonnegative counters."""

    def test_valid_prefix_matches_committed_summary(self):
        self.assertEqual(analyze.prefix(HERE / "prefix.csv"), SUMMARY["prefix"])
        self.assertIn(0, [int(row["l0_end"]) for row in summary_rows()])

    def test_duplicate_arm_order_is_rejected(self):
        def mutate(rows):
            row = next(r for r in rows
                       if int(r["pair"]) == 1 and r["comparison"] == "aa" and r["arm"] == "A")
            row["order"] = "1"
        self.rejects(mutate, "alternating arm order")

    def test_swapped_arm_order_is_rejected(self):
        # A valid {1, 2} permutation that violates the producer's alternating
        # schedule must fail, not just a duplicate position.
        def mutate(rows):
            pair = {(r["comparison"], r["arm"]): r for r in rows if int(r["pair"]) == 1}
            pair["aa", "A"]["order"] = "1"
            pair["aa", "B"]["order"] = "2"
        self.rejects(mutate, "alternating arm order")

    def test_zero_stall_on_the_cut_arm_is_accepted(self):
        def mutate(rows):
            cut = next(r for r in rows
                       if int(r["pair"]) == 1 and r["comparison"] == "ab" and r["arm"] == "B")
            cut["l0_stall_ns"] = "0"
        with tempfile.TemporaryDirectory() as directory:
            path = rewrite_prefix(Path(directory), mutate)
            result = analyze.prefix(path)
            self.assertLess(result["stall_ms_per_GiB"]["one_cut"],
                            SUMMARY["prefix"]["stall_ms_per_GiB"]["one_cut"])

    def test_nonpositive_read_arrival_p99_is_rejected(self):
        self.rejects(lambda rows: rows[0].update(read_arrival_p99_ns="0"), "arrival p99")

    def test_nonpositive_write_arrival_p99_is_rejected(self):
        self.rejects(lambda rows: rows[0].update(write_arrival_p99_ns="-1"), "arrival p99")

    def test_negative_aggregated_counter_is_rejected(self):
        self.rejects(lambda rows: rows[0].update(rewrite_jobs="-1"), "negative rewrite_jobs")

    def rejects(self, mutate, message):
        with tempfile.TemporaryDirectory() as directory:
            path = rewrite_prefix(Path(directory), mutate)
            with self.assertRaisesRegex(ValueError, message):
                analyze.prefix(path)


class WriterTrials(unittest.TestCase):
    """F30: recompute and verify the sensitivity gain before emitting it."""

    def test_valid_writer_matches_committed_summary(self):
        self.assertEqual(analyze.writer(HERE / "writer"), SUMMARY["writer"])
        for pair in analyze.writer(HERE / "writer")["paired"]:
            self.assertIsInstance(pair["sensitivity_gain_pct"], float)

    def test_mutated_first_gain_fails_with_the_traces_untouched(self):
        with tempfile.TemporaryDirectory() as directory:
            copied = Path(directory) / "writer"
            shutil.copytree(HERE / "writer", copied)
            traces = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
                      for path in copied.glob("trace-*.csv.gz")}
            summary = copied / "summary.jsonl"
            rows = [json.loads(line) for line in summary.read_text().splitlines()]
            rows[0]["sensitivity_p99_gain_percent"] = 88
            summary.write_text("".join(json.dumps(row) + "\n" for row in rows))
            with self.assertRaises(AssertionError):
                analyze.writer(copied)
            self.assertEqual(traces, {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
                                      for path in copied.glob("trace-*.csv.gz")})

    def test_cli_output_matches_committed_summary(self):
        result = subprocess.check_output(
            [sys.executable, "-B", str(HERE / "analyze.py"), str(HERE)],
            cwd=HERE, text=True)
        self.assertEqual(json.loads(result), SUMMARY)


def summary_rows():
    with (HERE / "prefix.csv").open() as source:
        return [dict(row) for row in csv.DictReader(source)]


if __name__ == "__main__":
    unittest.main()
