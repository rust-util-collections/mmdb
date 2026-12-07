"""Exercise the native engine summarizer and its replay packets."""
import csv
import gzip
import io
import json
from pathlib import Path
import re
import tempfile
import unittest

import replay_engine
import summarize_engine

HERE = Path(__file__).resolve().parent
ENGINE = HERE / "engine"
ARMS = {"A1", "A2", "AB1", "B"}


def read_packet(path):
    with gzip.open(path, "rt") as source:
        header = json.loads(next(source))
        rows = [json.loads(line) for line in source]
    return header, rows


def write_packet(path, header, rows):
    with gzip.open(path, "wt") as output:
        print(json.dumps(header), file=output)
        for row in rows:
            print(json.dumps(row), file=output)


def summarize_packet(path):
    buffer = io.StringIO()
    summarize_engine.summarize(path, csv.writer(buffer, lineterminator="\n"))
    return buffer.getvalue()


def replay_roles():
    return {"control": ENGINE / "handoff-async-1-5.jsonl.gz",
            "handoff": ENGINE / "mixed-async-1-5.jsonl.gz"}


class ReplayHeaderTests(unittest.TestCase):
    """F16: retain the campaign seed base through the real replay metadata."""

    def package(self, where, header, rows):
        metadata = replay_engine.replay_metadata(header, replay_roles(), where)
        packet = where / "replay.jsonl.gz"
        write_packet(packet, {"metadata": metadata}, rows)
        return metadata, packet

    def test_seed_base_survives_replay_and_keeps_round_seeds(self):
        packet_header, rows = read_packet(ENGINE / "handoff-async-1-5.jsonl.gz")
        header = packet_header["metadata"]
        with tempfile.TemporaryDirectory() as directory:
            where = Path(directory)
            metadata, packet = self.package(where, header, rows)
            self.assertEqual(metadata["seed_base"], header["seed_base"])
            self.assertEqual(metadata["seed_base"], 20261126)
            self.assertEqual(summarize_packet(packet), (ENGINE / "handoff-async-1-5.csv").read_text())

            zero = dict(header, seed_base=0)
            zero_metadata = replay_engine.replay_metadata(zero, replay_roles(), where)
            self.assertEqual(zero_metadata["seed_base"], 0)

            legacy = {key: value for key, value in header.items() if key != "seed_base"}
            legacy_metadata = replay_engine.replay_metadata(legacy, replay_roles(), where)
            self.assertNotIn("seed_base", legacy_metadata)
            legacy_packet = where / "legacy.jsonl.gz"
            write_packet(legacy_packet, {"metadata": legacy_metadata}, rows)
            self.assertEqual(summarize_packet(legacy_packet),
                             (ENGINE / "handoff-async-1-5.csv").read_text())

    def test_copying_round_one_seed_into_round_two_fails(self):
        packet_header, rows = read_packet(ENGINE / "handoff-async-1-5.jsonl.gz")
        header = packet_header["metadata"]
        first_seed = next(row["settings"]["SEED"] for row in rows if row["round"] == 1)
        expected_second = next(row["settings"]["SEED"] for row in rows if row["round"] == 2)
        self.assertNotEqual(first_seed, expected_second)
        mutated = json.loads(json.dumps(rows))
        for row in mutated:
            if row["round"] != 2:
                continue
            row["settings"]["SEED"] = first_seed
            row["config"]["seed"] = first_seed
            row["raw"] = row["raw"].replace(f"seed={expected_second}", f"seed={first_seed}")
        with tempfile.TemporaryDirectory() as directory:
            _, packet = self.package(Path(directory), header, mutated)
            with self.assertRaisesRegex(ValueError, "seed mismatch"):
                summarize_packet(packet)


class SyncLabelTests(unittest.TestCase):
    """F25: bind the handoff/mixed case suffix to SYNC on every arm."""

    PACKETS = ("handoff-async-1-5", "mixed-async-1-5")

    def test_handoff_rejects_consistent_split_placement(self):
        header, rows = read_packet(ENGINE / "handoff-async-1-5.jsonl.gz")
        for row in rows:
            if row["arm"] in ARMS:
                row["settings"]["PLACEMENT"] = "split"
                row["raw"] = row["raw"].replace("placement=hot", "placement=split").replace("dbs=1", "dbs=2")
        with tempfile.TemporaryDirectory() as directory:
            packet = Path(directory) / "split.jsonl.gz"
            write_packet(packet, header, rows)
            with self.assertRaisesRegex(ValueError, "mislabeled or mismatched"):
                summarize_packet(packet)

    def test_tracked_packets_match_their_committed_csv(self):
        for name in self.PACKETS:
            with self.subTest(packet=name):
                self.assertEqual(summarize_packet(ENGINE / (name + ".jsonl.gz")),
                                 (ENGINE / (name + ".csv")).read_text())

    def test_sync_suffix_mismatch_is_rejected(self):
        for name in self.PACKETS:
            with self.subTest(packet=name), tempfile.TemporaryDirectory() as directory:
                header, rows = read_packet(ENGINE / (name + ".jsonl.gz"))
                measured = [row for row in rows if row["arm"] in ARMS]
                self.assertEqual(len(measured), 20)
                label = measured[0]["case"]
                self.assertTrue(label.endswith("-false"))
                for row in measured:
                    self.assertEqual(row["case"], label)
                    row["settings"]["SYNC"] = "true"
                    row["config"]["sync"] = "true"
                    row["raw"] = row["raw"].replace("sync=false", "sync=true")
                packet = Path(directory) / (name + ".jsonl.gz")
                write_packet(packet, header, rows)
                with self.assertRaisesRegex(ValueError, "mislabeled or mismatched"):
                    summarize_packet(packet)

    def test_unknown_sync_token_is_rejected_even_when_fields_agree(self):
        # The producer only emits "true"/"false". A label, settings entry and
        # emitted config that agree on any other token must still fail.
        for name in self.PACKETS:
            with self.subTest(packet=name), tempfile.TemporaryDirectory() as directory:
                header, rows = read_packet(ENGINE / (name + ".jsonl.gz"))
                for row in rows:
                    if row["arm"] not in ARMS:
                        continue
                    row["case"] = row["case"].replace("-false", "-unknown").replace("-true", "-unknown")
                    row["settings"]["SYNC"] = "unknown"
                    row["config"]["sync"] = "unknown"
                    row["raw"] = (row["raw"].replace("sync=false", "sync=unknown")
                                  .replace("sync=true", "sync=unknown"))
                packet = Path(directory) / (name + ".jsonl.gz")
                write_packet(packet, header, rows)
                with self.assertRaisesRegex(ValueError, "mislabeled or mismatched"):
                    summarize_packet(packet)


class ProducerValidationTests(unittest.TestCase):
    """Apply the engine_profile producer's schedule invariants to the sibling."""

    PACKETS = ("handoff-async-1-5", "mixed-async-1-5")

    def assert_rejected(self, name, mutate, pattern):
        header, rows = read_packet(ENGINE / (name + ".jsonl.gz"))
        mutate(rows)
        with tempfile.TemporaryDirectory() as directory:
            packet = Path(directory) / (name + ".jsonl.gz")
            write_packet(packet, header, rows)
            with self.assertRaisesRegex(ValueError, pattern):
                summarize_packet(packet)

    def measured_row(self, rows):
        return next(row for row in rows if row["arm"] in ARMS and row["round"] == 1)

    def test_tracked_packets_still_summarize(self):
        for name in self.PACKETS:
            with self.subTest(packet=name):
                self.assertTrue(summarize_packet(ENGINE / (name + ".jsonl.gz")))

    def test_rate_and_duration_are_mutually_exclusive(self):
        def mutate(rows):
            row = self.measured_row(rows)
            row["settings"]["SECONDS"] = 8
            row["config"]["seconds"] = 8
        self.assert_rejected("mixed-async-1-5", mutate, "mutually exclusive")

    def test_mixed_round_without_its_calibrated_rate_is_rejected(self):
        # Every mixed case is paced with a positive calibrated rate over a
        # fixed count; a rate-less duration would skip the fixed-count check.
        for seconds in (0, 8):
            with self.subTest(seconds=seconds):
                def mutate(rows, seconds=seconds):
                    # Mutate every measured arm consistently so the cross-arm
                    # checks pass and only the pacing invariant rejects it.
                    for row in rows:
                        if row["case"] != "mixed-false" or row["round"] != 1 or row["arm"] not in ARMS:
                            continue
                        row["settings"]["RATE"] = 0
                        row["settings"]["SECONDS"] = seconds
                        lines = row["raw"].splitlines()
                        for index, line in enumerate(lines):
                            if line.startswith("config "):
                                line = re.sub(r"(\brate=)[0-9.]+", r"\g<1>0", line, count=1)
                                line = re.sub(r"(\bseconds=)[0-9.]+", rf"\g<1>{seconds}", line, count=1)
                                lines[index] = line
                                break
                        row["raw"] = "\n".join(lines)
                self.assert_rejected("mixed-async-1-5", mutate, "missing mixed pacing rate")

    def test_nonpositive_batch_entries_is_rejected(self):
        def mutate(rows):
            self.measured_row(rows)["settings"]["BATCH_ENTRIES"] = 0
        self.assert_rejected("mixed-async-1-5", mutate, "invalid BATCH_ENTRIES")

    def test_sample_count_cannot_exceed_completions(self):
        for count in (0, 999999999):
            def mutate(rows):
                row = self.measured_row(rows)
                row["raw"] = re.sub(r"(class op=SmallPut[^\n]*\bsampled=)[0-9]+",
                                    rf"\g<1>{count}", row["raw"], count=1)
            with self.subTest(count=count):
                self.assert_rejected("mixed-async-1-5", mutate, "invalid retained sample count")

    def test_duration_sample_count_cannot_exceed_reservoir(self):
        def mutate(rows):
            row = next(r for r in rows if r["case"] == "all-saturation" and r["arm"] in ARMS)
            row["raw"] = re.sub(r"(class op=Read[^\n]*\bsampled=)[0-9]+",
                                rf"\g<1>{row['settings']['OPS'] + 1}", row["raw"], count=1)
        self.assert_rejected("memory-all-1-5", mutate, "retained samples exceed the reservoir")

    def test_memory_case_name_binds_load_and_placement(self):
        self.assertTrue(summarize_packet(ENGINE / "memory-all-1-5.jsonl.gz"))
        for first, second in (("all-paced", "all-saturation"), ("hot-paced", "all-paced")):
            def mutate(rows):
                for row in rows:
                    if row["case"] == first:
                        row["case"] = second
                    elif row["case"] == second:
                        row["case"] = first
            with self.subTest(first=first, second=second):
                self.assert_rejected("memory-all-1-5", mutate, "mislabeled or mismatched")

    def test_nonpositive_batch_ratio_is_rejected(self):
        def mutate(rows):
            self.measured_row(rows)["settings"]["BATCH_RATIO"] = 0
        self.assert_rejected("mixed-async-1-5", mutate, "invalid BATCH_RATIO")

    def test_invalid_rate_or_duration_type_is_rejected(self):
        for field, value in (("RATE", -1), ("RATE", True),
                             ("SECONDS", -1), ("SECONDS", True)):
            with self.subTest(field=field, value=value):
                def mutate(rows, field=field, value=value):
                    self.measured_row(rows)["settings"][field] = value
                self.assert_rejected("handoff-async-1-5", mutate, f"invalid {field}")

    def test_negative_l0_latency_is_rejected(self):
        cases = (("l0-fence-1-5", "read_arrival_p99_ns", "read_p99_us"),
                 ("l0-parallel-1-5", "write_arrival_p99_ns", "write_p99_us"))
        for name, field, metric in cases:
            with self.subTest(packet=name):
                def mutate(rows, field=field):
                    row = self.measured_row(rows)
                    row["raw"] = re.sub(rf"({field}=)-?[0-9.]+", r"\g<1>-1", row["raw"], count=1)
                self.assert_rejected(name, mutate, f"nonpositive or nonfinite {metric}")

    def test_mixed_and_handoff_reject_mismatched_database_count(self):
        def mutate_handoff(rows):
            row = next(r for r in rows if r["arm"] == "B" and r["round"] == 1)
            row["raw"] = row["raw"].replace("dbs=1", "dbs=16", 1)
        self.assert_rejected("handoff-async-1-5", mutate_handoff, "unexpected stream, DB or batch-entry count")

        def mutate_mixed(rows):
            row = next(r for r in rows if r["arm"] == "B" and r["round"] == 1)
            row["raw"] = row["raw"].replace("dbs=2", "dbs=1", 1)
        self.assert_rejected("mixed-async-1-5", mutate_mixed, "unexpected stream, DB or batch-entry count")

    def test_handoff_rejects_omitted_placement(self):
        def mutate(rows):
            for row in rows:
                if row["arm"] in ARMS and row["round"] == 1:
                    row["settings"].pop("PLACEMENT", None)
                    row["raw"] = row["raw"].replace("placement=hot ", "", 1)
        self.assert_rejected("handoff-async-1-5", mutate, "mislabeled or mismatched")


if __name__ == "__main__":
    unittest.main()
