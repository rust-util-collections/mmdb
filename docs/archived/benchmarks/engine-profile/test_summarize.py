"""Small deterministic tests for the evidence summaries, without timed engine runs."""
import csv
import gzip
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from summarize import summarize, validate_record

PROFILE = Path(__file__).resolve().parent


def summary(suite, records, rounds=5, seed=0, include_seed=True):
    meta = {"suite": suite, "rounds": rounds, "binary_sha256": {}}
    if include_seed:
        meta["seed"] = seed
    out = io.StringIO()
    summarize(meta, records, csv.writer(out))
    return list(csv.DictReader(io.StringIO(out.getvalue())))


def mixed_classes(ops, names):
    """The producer's fixed-count schedule for a mixed control or mode."""
    batches = (ops + 127) // 128
    schedule = {"SmallPut": (ops, ops * 144), "Batch": (batches, batches * 4096 * 272),
                "Read": (ops, 0), "FreshSnapshot": (ops, 0), "HeldSnapshot": (ops, 0)}
    return {name: {"offered": count, "completed": count, "rejected": 0, "sampled": count,
                   "bytes": total, "outstanding_half": 1, "outstanding_end": 1,
                   "arrival_p99_us": 100}
            for name, (count, total) in schedule.items() if name in names}


def memory_classes(ops, entries=64):
    batches = 16 * ops
    schedule = {"SmallPut": (ops, ops * 144), "Batch": (batches, batches * entries * 272),
                "Read": (ops, 0)}
    return {name: {"offered": count, "completed": count, "rejected": 0, "sampled": count,
                   "bytes": total, "outstanding_half": 0, "outstanding_end": 0,
                   "arrival_p99_us": 100}
            for name, (count, total) in schedule.items()}


def handoff_trials(rounds=5):
    records = []
    for sync in ("false", "true"):
        for case in ("same-db", "writer", "reader", "writer-paced", "reader-paced"):
            kind = case.split("-")[0]
            names = {"writer": ["SmallPut"], "reader": ["Read"]}.get(
                kind, ["SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"])
            for i in range(1, rounds + 1):
                for arm, p99 in (("A1", 100), ("B", 80), ("A2", 102)):
                    classes = mixed_classes(10_000, names)
                    for values in classes.values():
                        values["arrival_p99_us"] = p99
                    records.append({"mode": "mixed", "case": f"{case}-{sync}", "round": i, "arm": arm,
                                    "settings": {"OPS": 10_000, "SEED": i, "SYNC": sync,
                                                 "RATE": 0 if case in ("writer", "reader") else 1000,
                                                 "CONTROL": kind if kind in ("writer", "reader") else "mixed"},
                                    "run": {"seconds": 1, "peak_kib": 600, "compaction_output_bytes": 22_363_712},
                                    "classes": classes})
    return records


class SummaryTest(unittest.TestCase):
    def test_same_db_rejects_consistent_split_placement(self):
        records = handoff_trials()
        for record in records:
            if record["case"] == "same-db-false":
                record["settings"]["PLACEMENT"] = "split"
                record["run"].update(placement="split", dbs=2)
        with self.assertRaisesRegex(ValueError, "same-db case requires hot placement"):
            summary("handoff", records)

    def test_paired_gain_noise_and_logical_bytes(self):
        rows = {(r["case"], r["metric"]): r for r in summary("handoff", handoff_trials())}
        primary = rows["same-db-false", "SmallPut_p99_us"]
        self.assertEqual(primary["status"], "primary-met")
        self.assertEqual(float(primary["paired_gain_pct"]), 20)
        self.assertEqual(float(primary["aa_max_abs_pct"]), 2)
        self.assertEqual(float(primary["gain_min_pct"]), 20)
        self.assertEqual(float(primary["gain_max_pct"]), 20)
        # 22,363,712 newly written SST bytes over 89,454,848 logical write bytes.
        self.assertEqual(float(rows["same-db-false", "sst_output_per_logical_byte"]["arm_median"]), 0.25)
        self.assertEqual(rows["reader-false", "sst_output_per_logical_byte"]["status"], "undefined-denominator")

    def test_reservoir_size_controls_p99_qualification(self):
        records = handoff_trials()
        candidate = next(r for r in records if (r["case"], r["round"], r["arm"]) == ("same-db-false", 3, "B"))
        candidate["classes"]["SmallPut"]["sampled"] = 9_999
        rows = summary("handoff", records)
        p99 = next(r for r in rows if (r["case"], r["metric"]) == ("same-db-false", "SmallPut_p99_us"))
        self.assertEqual((p99["eligible_pairs"], p99["paired_gain_pct"], p99["status"]),
                         ("4", "", "insufficient-p99-samples"))

    def test_favorable_sign_count_covers_all_eligible_rounds(self):
        def verdict(latencies):
            records = handoff_trials(rounds=7)
            for record in records:
                if record["case"] == "same-db-false" and record["arm"] == "B":
                    record["classes"]["SmallPut"]["arrival_p99_us"] = latencies[record["round"] - 1]
            rows = summary("handoff", records, rounds=7)
            row = next(r for r in rows if (r["case"], r["metric"]) == ("same-db-false", "SmallPut_p99_us"))
            return row["status"], int(row["improved_pairs"])

        # The same totals and signs are permuted across the first five rounds.
        # Counting only those rounds would fail the first order and pass the second.
        self.assertEqual(verdict([80, 80, 80, 101, 101, 80, 80]), ("primary-met", 5))
        self.assertEqual(verdict([80, 80, 80, 80, 101, 101, 80]), ("primary-met", 5))
        # The existing favorable-count threshold still applies to all seven.
        self.assertEqual(verdict([80, 80, 80, 101, 101, 101, 80]), ("primary-met", 4))
        self.assertEqual(verdict([80, 80, 101, 101, 101, 101, 80]), ("primary-unmet", 3))

    def test_round_seed_distinguishes_absent_base_from_zero(self):
        self.assertTrue(summary("handoff", handoff_trials(), seed=0))
        drifted = handoff_trials()
        drifted[0]["settings"]["SEED"] = 2
        with self.assertRaisesRegex(ValueError, "unexpected round seed"):
            summary("handoff", drifted, seed=0)
        unseeded = handoff_trials()
        for record in unseeded:
            record["settings"]["SEED"] = 999
        self.assertTrue(summary("handoff", unseeded, include_seed=False))

    def test_rejects_invalid_p99_and_backlog_in_summary(self):
        for field, value in (("arrival_p99_us", 0), ("arrival_p99_us", -1),
                             ("arrival_p99_us", float("nan")), ("arrival_p99_us", float("inf")),
                             ("outstanding_half", -1), ("outstanding_end", -1)):
            records = handoff_trials()
            records[0]["classes"]["SmallPut"][field] = value
            with self.assertRaises(ValueError):
                summary("handoff", records)

    def test_sync_case_label_binds_settings_and_emitted_config(self):
        def configured(records):
            for record in records:
                record["config"] = {
                    "mode": "mixed", "ops": 10_000, "rate": record["settings"]["RATE"],
                    "seconds": 0, "buffer_mib": 16,
                    "depth": 4, "pool_mib": 64, "seed": record["settings"]["SEED"],
                    "entropy": "true", "sync": record["settings"]["SYNC"], "sample": "false",
                }
            return records

        self.assertTrue(summary("handoff", configured(handoff_trials())))

        # Every handoff case name embeds its durability mode.
        for case in ("same-db-false", "writer-false", "reader-paced-false"):
            with self.subTest(case=case):
                records = configured(handoff_trials())
                for record in records:
                    if record["case"] == case:
                        record["settings"]["SYNC"] = "true"
                with self.assertRaisesRegex(ValueError, "sync label disagrees with settings"):
                    summary("handoff", records)

        records = configured(handoff_trials())
        bad = next(r for r in records if (r["case"], r["round"], r["arm"]) == ("same-db-false", 1, "B"))
        bad["config"]["sync"] = "true"
        with self.assertRaisesRegex(ValueError, "sync label disagrees with emitted config"):
            summary("handoff", records)

    def test_fixed_count_schedule_completions_and_bytes(self):
        self.assertTrue(summary("handoff", handoff_trials()))

        counted = handoff_trials()
        counted[0]["classes"]["Batch"]["offered"] = counted[0]["classes"]["Batch"]["completed"] = 80
        counted[0]["classes"]["Batch"]["sampled"] = 80
        with self.assertRaisesRegex(ValueError, "unexpected Batch completion or bytes"):
            summary("handoff", counted)

        candidate = handoff_trials()
        batch = next(r for r in candidate if r["case"] == "same-db-false" and r["round"] == 1 and r["arm"] == "B")["classes"]["Batch"]
        batch["offered"] = batch["completed"] = batch["sampled"] = 80
        with self.assertRaisesRegex(ValueError, "unexpected Batch completion or bytes"):
            summary("handoff", candidate)

        byted = handoff_trials()
        byted[0]["classes"]["Batch"]["bytes"] += 1
        with self.assertRaisesRegex(ValueError, "unexpected Batch completion or bytes"):
            summary("handoff", byted)

        reader = handoff_trials()
        read = next(r for r in reader if (r["case"], r["round"], r["arm"]) == ("reader-false", 1, "A1"))
        read["classes"]["Read"]["bytes"] = 1
        with self.assertRaisesRegex(ValueError, "unexpected Read completion or bytes"):
            summary("handoff", reader)

        # A duration-based run (the memory suite's saturation arm) legitimately
        # completes whatever fits its window, but retains at most the
        # producer's OPS-sized reservoir and each class's logical bytes must
        # follow its completed call count.
        def duration_record():
            record = {"mode": "memory", "case": "envelope-hot-saturation", "arm": "A1", "round": 1,
                      "settings": {"OPS": 10, "SECONDS": 8, "PLACEMENT": "hot"},
                      "run": {"seconds": 1, "peak_kib": 600, "compaction_output_bytes": 0},
                      "classes": memory_classes(10)}
            for name, values in record["classes"].items():
                values["offered"] = values["completed"] = values["completed"] + 7
                values["sampled"] = min(values["sampled"], record["settings"]["OPS"])
                values["bytes"] = values["completed"] * (
                    64 * 272 if name == "Batch" else 144 if name == "SmallPut" else 0)
            return record

        validate_record(duration_record())

        # Arbitrary totals on a duration-based record must not inflate the
        # reported user_bytes_s or sst_output_per_logical_byte.
        for name in ("Read", "Batch"):
            record = duration_record()
            record["classes"][name]["bytes"] += 1
            with self.assertRaisesRegex(ValueError, f"unexpected {name} logical bytes"):
                validate_record(record)

        # Historical fixed-count records without a reservoir sampled all calls.
        historical = handoff_trials()
        for record in historical:
            for values in record["classes"].values():
                del values["sampled"]
        self.assertTrue(summary("handoff", historical))

        # Memory derives 16 batches per put with the producer's 64-entry default.
        memory = {"mode": "memory", "case": "envelope-hot-paced", "arm": "A1", "round": 0,
                  "settings": {"OPS": 10, "RATE": 1000, "SECONDS": 0, "PLACEMENT": "hot"},
                  "run": {"seconds": 1, "peak_kib": 600, "compaction_output_bytes": 0},
                  "classes": memory_classes(10)}
        validate_record(memory)
        memory["classes"]["Batch"].update(offered=161, completed=161, sampled=161)
        with self.assertRaisesRegex(ValueError, "unexpected Batch completion or bytes"):
            validate_record(memory)

        # A mixed case honors an explicit batch ratio and entry size.
        ratio = {"mode": "mixed", "case": "sync-false-entropy-false", "arm": "A1", "round": 0,
                 "settings": {"OPS": 1000, "RATE": 1000, "SECONDS": 0, "BATCH_RATIO": 200, "BATCH_ENTRIES": 8},
                 "run": {"seconds": 1, "peak_kib": 600, "compaction_output_bytes": 0},
                 "classes": {"SmallPut": {"offered": 1000, "completed": 1000, "rejected": 0,
                                          "sampled": 1000, "bytes": 144_000, "outstanding_half": 0,
                                          "outstanding_end": 0, "arrival_p99_us": 10},
                             "Batch": {"offered": 5, "completed": 5, "rejected": 0, "sampled": 5,
                                       "bytes": 5 * 8 * 272, "outstanding_half": 0,
                                       "outstanding_end": 0, "arrival_p99_us": 10},
                             "Read": {"offered": 1000, "completed": 1000, "rejected": 0, "sampled": 1000,
                                      "bytes": 0, "outstanding_half": 0, "outstanding_end": 0,
                                      "arrival_p99_us": 10},
                             "FreshSnapshot": {"offered": 1000, "completed": 1000, "rejected": 0,
                                               "sampled": 1000, "bytes": 0, "outstanding_half": 0,
                                               "outstanding_end": 0, "arrival_p99_us": 10},
                             "HeldSnapshot": {"offered": 1000, "completed": 1000, "rejected": 0,
                                              "sampled": 1000, "bytes": 0, "outstanding_half": 0,
                                              "outstanding_end": 0, "arrival_p99_us": 10}}}
        validate_record(ratio)

    def test_memory_tail_uses_independent_aa_and_ab_references(self):
        records = []
        for placement, rate in (("hot", 251), ("all", 1381)):
            for i in range(1, 6):
                for arm, latency in (("A1", 100), ("A2", 103), ("AB1", 150), ("q2-b10", 180)):
                    q, b = (2, 10) if arm == "q2-b10" else (4, 6)
                    classes = {name: {"offered": count, "completed": count, "sampled": count,
                                      "bytes": total_bytes, "rejected": 0, "outstanding_half": 0,
                                      "outstanding_end": 0, "arrival_p99_us": latency}
                               for name, count, total_bytes in (("SmallPut", 20000, 2_880_000), ("Read", 20000, 0),
                                                                ("Batch", 320000, 2_785_280_000))}
                    records.append({"case": f"envelope-{placement}-paced", "round": i, "binary": "control",
                                    "mode": "memory", "arm": arm,
                                    "config": {"mode": "memory", "entropy": "true", "sync": "false", "depth": q,
                                               "buffer_mib": b, "rate": rate, "ops": 20000, "seed": i, "pool_mib": 256,
                                               "seconds": 0, "sample": "false"},
                                    "settings": {"RATE": rate, "OPS": 20000, "SEED": i, "SECONDS": 0,
                                                 "POOL_MIB": 256, "BATCH_ENTRIES": 32, "IMMUTABLES": q,
                                                 "BUFFER_MIB": b, "PLACEMENT": placement},
                                    "run": {"seconds": 1, "peak_kib": 555, "compaction_output_bytes": 10,
                                            "dbs": 16, "placement": placement, "instrumented": "false"},
                                    "classes": classes})
        for row in summary("memory-tail", records):
            if row["metric"] == "SmallPut_p99_us":
                self.assertEqual((float(row["control_median"]), float(row["paired_gain_pct"]),
                                  float(row["aa_max_abs_pct"]), row["status"]), (150, -20, 3, "guard-regression"))
        with self.assertRaisesRegex(ValueError, "missing or unexpected arms"):
            summary("memory-tail", [r for r in records if r["arm"] != "AB1"])
        records[-1]["classes"]["SmallPut"]["outstanding_end"] = 300
        for rss, expected in ((555, "within"), ((1 << 20) + 1, "over")):
            records[-1]["run"]["peak_kib"] = rss
            rows = {r["metric"]: r for r in summary("memory-tail", records)
                    if r["case"] == records[-1]["case"]}
            self.assertEqual(rows["peak_kib"]["arm_rss_status"], expected)
            self.assertEqual(float(rows["peak_kib"]["arm_max"]), rss)
            self.assertEqual(rows["peak_kib"]["status"], "offered-load-unqualified")
            self.assertEqual(rows["SmallPut_p99_us"]["status"], "offered-load-unqualified")
        for observed, field, wrong in ((records[-1]["config"], "depth", 4),
                                       (records[-1]["run"], "placement", "hot")):
            original = observed[field]
            observed[field] = wrong
            with self.assertRaisesRegex(ValueError, "unexpected memory-tail"):
                summary("memory-tail", records)
            observed[field] = original
        batch = records[-1]["classes"]["Batch"]
        batch["bytes"] *= 2
        with self.assertRaisesRegex(ValueError, "incomplete memory-tail Batch"):
            summary("memory-tail", records)
        batch["bytes"] //= 2
        records[-1]["settings"]["RATE"] = 1380
        with self.assertRaisesRegex(ValueError, "unexpected memory-tail"):
            summary("memory-tail", records)

    def test_reject_missing_pair_or_inconsistent_settings(self):
        records = handoff_trials()
        for excluded in (lambda r: r["case"] == "reader-paced-false",
                         lambda r: r["round"] == 5,
                         lambda r: (r["case"], r["round"], r["arm"]) == ("reader-true", 3, "B")):
            with self.assertRaises(ValueError):
                summary("handoff", [r for r in records if not excluded(r)])
        candidate = next(r for r in records if r["arm"] == "B")
        candidate["settings"]["PLACEMENT"] = "hot"
        with self.assertRaisesRegex(ValueError, "mismatched PLACEMENT"):
            summary("handoff", records)

    def test_memory_reports_candidate_and_both_reference_rss_peaks_separately(self):
        records = []
        sweeps = {"buffer": ((4, 16), (1, 16), (2, 16)), "envelope": ((4, 6), (1, 15), (2, 10))}
        for sweep, (control, *candidates) in sweeps.items():
            for placement in ("hot", "all"):
                for q, b in (control, *candidates):
                    for name in (["A1", "A2"] if (q, b) == control else [f"q{q}-b{b}"]):
                        for load in ("paced", "saturation"):
                            # Only the second control run crosses 1 GiB.
                            rss = (1 << 20) + 1 if name == "A2" else (1 << 20) - 1
                            rec = {"case": f"{sweep}-{placement}-{load}", "arm": name, "round": 1,
                                   "mode": "memory", "settings": {"IMMUTABLES": q, "BUFFER_MIB": b,
                                                                    "OPS": 10_000, "SEED": 1, "PLACEMENT": placement,
                                                                    "BATCH_ENTRIES": 32,
                                                                   "RATE": 1000 if load == "paced" else 0,
                                                                   "SECONDS": 1 if load == "saturation" else 0},
                                   "run": {"seconds": 1, "peak_kib": rss, "compaction_output_bytes": 50},
                                   "classes": memory_classes(10_000, 32)}
                            records.append(rec)
                    records.append({**rec, "round": 0, "case": f"gauge-{sweep}-{placement}",
                                    "arm": f"q{q}-b{b}", "sampled_peaks": {"active_bytes": 10}})
        rss_rows = [r for r in summary("memory", records, rounds=1) if r["metric"] == "peak_kib"]
        self.assertEqual(len(rss_rows), 16)
        for r in rss_rows:
            self.assertEqual((int(r["reference_max"]), int(r["arm_max"])), ((1 << 20) + 1, (1 << 20) - 1))
            self.assertEqual((r["reference_rss_status"], r["arm_rss_status"], r["matched_rss_budget"]),
                             ("over", "within", "limited"))

    def test_reopen_separates_geometry_and_mode(self):
        records = []
        for size in (10_000, 100_000):
            for q, b, read_only in [(4, 16, False), (2, 16, False), (1, 16, False),
                                    (1, 15, False), (2, 10, False), (4, 6, False), (4, 6, True)]:
                for i in range(1, 6):
                    records.append({"case": "read-only" if read_only else "durable-residual-wal",
                                    "arm": str(size) if read_only else f"q{q}-b{b}", "round": i,
                                    "settings": {"OPS": size, "SEED": i, "BUFFER_MIB": b, "IMMUTABLES": q,
                                                 "PREPARE_MIB": 64, "READ_ONLY": str(read_only).lower()},
                                    "reopen": {"rows": size, "wal_bytes": size * 160, "open_us": b + i,
                                               "open_rss_kib": 512, "open_peak_kib": 600,
                                               "after_verify_peak_kib": 800}})
        # A 4 KiB allocation between Linux HWM and RSS samples is observable.
        records[-1]["reopen"]["open_rss_kib"] = records[-1]["reopen"]["open_peak_kib"] + 4
        rows = summary("reopen", records)
        self.assertEqual(len(rows), 14)
        self.assertTrue(all(int(r["repetitions"]) == 5 for r in rows))
        for r in rows:
            self.assertEqual(float(r["open_us_median"]), int(r["buffer_mib"]) + 3)
        with self.assertRaisesRegex(ValueError, "incomplete reopen"):
            summary("reopen", records[:-1])
        records[-1]["reopen"]["wal_bytes"] += 1
        with self.assertRaisesRegex(ValueError, "unequal residual WAL"):
            summary("reopen", records)

    def test_rejects_swapped_arms_and_drifted_child_config(self):
        records = handoff_trials()
        for r in records:
            r["binary"] = "candidate" if r["arm"] == "B" else "control"
            r["config"] = {
                "mode": "mixed",
                "ops": 10_000,
                "rate": r["settings"]["RATE"],
                "seconds": 0,
                "buffer_mib": 16,
                "depth": 4,
                "pool_mib": 64,
                "seed": r["settings"]["SEED"],
                "entropy": "true",
                "sync": r["settings"]["SYNC"],
                "sample": "false",
            }
        self.assertTrue(summary("handoff", records))

        # Swapping control and candidate binaries under A1/B must fail.
        a1 = next(r for r in records if (r["case"], r["round"], r["arm"]) == ("same-db-false", 1, "A1"))
        b = next(r for r in records if (r["case"], r["round"], r["arm"]) == ("same-db-false", 1, "B"))
        a1["binary"], b["binary"] = "candidate", "control"
        with self.assertRaises(ValueError):
            summary("handoff", records)
        a1["binary"], b["binary"] = "control", "candidate"

        # Drifted child config field must fail.
        b["config"]["buffer_mib"] = 6
        with self.assertRaises(ValueError):
            summary("handoff", records)
        b["config"]["buffer_mib"] = 16

        # Swapping hot/split placement labels in mixed suite must fail.
        mixed = [
            {"case": "single-stream", "arm": "reader", "round": 0, "mode": "mixed",
             "settings": {"CONTROL": "reader", "OPS": 10_000}, "run": {"seconds": 1, "peak_kib": 500, "compaction_output_bytes": 0},
             "classes": mixed_classes(10_000, ["Read"])},
            {"case": "single-stream", "arm": "writer", "round": 0, "mode": "mixed",
             "settings": {"CONTROL": "writer", "OPS": 10_000}, "run": {"seconds": 1, "peak_kib": 500, "compaction_output_bytes": 100},
             "classes": mixed_classes(10_000, ["SmallPut"])},
        ]
        ops = ["SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"]
        for sync in ("false", "true"):
            for entropy in ("false", "true"):
                for i in range(1, 6):
                    for arm, placement in (("A1", "split"), ("A2", "split"), ("split", "hot")):
                        mixed.append({"mode": "mixed", "case": f"sync-{sync}-entropy-{entropy}",
                                      "round": i, "arm": arm,
                                      "settings": {"OPS": 10000, "SEED": i, "SYNC": sync, "RATE": 1000,
                                                   "ENTROPY": entropy, "PLACEMENT": placement},
                                      "run": {"seconds": 1, "peak_kib": 500, "compaction_output_bytes": 100},
                                      "classes": mixed_classes(10_000, ops)})
        with self.assertRaises(ValueError):
            summary("mixed", mixed)


def load_packet(name):
    with gzip.open(PROFILE / name, "rt") as source:
        metadata = json.loads(next(source))["metadata"]
        return metadata, [json.loads(line) for line in source]


def packet_summary(metadata, records):
    out = io.StringIO()
    summarize(metadata, records, csv.writer(out))
    return list(csv.DictReader(io.StringIO(out.getvalue())))


class TrackedPacketTest(unittest.TestCase):
    def test_negative_saturation_is_rejected_before_opening_output(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output.jsonl.gz"
            result = subprocess.run(
                [sys.executable, "-B", str(PROFILE / "run.py"), "memory", sys.executable,
                 str(output), "--cpus", "native", "--tmpdir", directory,
                 "--saturation-seconds", "-1"],
                text=True, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("saturation-seconds must be non-negative", result.stderr)
            self.assertFalse(output.exists())

    def test_nonpositive_handoff_rates_are_rejected_before_opening_output(self):
        for bad_rates in (("0", "10"), ("10", "-1")):
            with self.subTest(rates=bad_rates), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "output.jsonl.gz"
                result = subprocess.run(
                    [sys.executable, "-B", str(PROFILE / "run.py"), "handoff", sys.executable,
                     str(output), "--candidate", sys.executable, "--cpus", "native",
                     "--tmpdir", directory, "--handoff-rates", *bad_rates],
                    text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("handoff-rates must be positive", result.stderr)
                self.assertFalse(output.exists())

    def test_memory_control_cannot_hide_classes(self):
        for zero in (False, True):
            metadata, records = (self.zero_saturation_packet() if zero
                                 else load_packet("final-memory.jsonl.gz"))
            target = next(r for r in records if r["case"] == "buffer-hot-saturation")
            target["settings"]["CONTROL"] = "writer"
            target["classes"] = {"SmallPut": target["classes"]["SmallPut"]}
            with self.assertRaisesRegex(ValueError, "invalid memory control"):
                packet_summary(metadata, records)

    def test_backlog_does_not_hide_invalid_later_arm(self):
        metadata, records = load_packet("final-memory.jsonl.gz")
        rows = [r for r in records if r["case"] == "buffer-hot-paced" and r["round"] == 1]
        next(r for r in rows if r["arm"] == "A1")["classes"]["Read"]["outstanding_end"] = 500
        next(r for r in rows if r["arm"] == "q1-b16")["classes"]["Batch"]["streams"] = 1
        with self.assertRaisesRegex(ValueError, "invalid stream count"):
            packet_summary(metadata, records)

    def zero_saturation_packet(self):
        metadata, records = load_packet("final-memory.jsonl.gz")
        metadata["saturation_seconds"] = 0
        for record in records:
            if record["case"].endswith("-saturation"):
                settings = record["settings"]
                settings["SECONDS"] = 0
                record["config"]["seconds"] = 0
                for name, values in memory_classes(
                        settings["OPS"], settings.get("BATCH_ENTRIES", 64)).items():
                    for key in ("offered", "completed", "sampled", "bytes"):
                        record["classes"][name][key] = values[key]
        return metadata, records

    def test_zero_saturation_packet_fixed_count(self):
        metadata, records = self.zero_saturation_packet()
        self.assertTrue(packet_summary(metadata, records))
        target = next(r for r in records if r["case"] == "buffer-hot-saturation")
        for name, field in (("SmallPut", "completed"), ("Batch", "bytes"), ("Read", "bytes")):
            with self.subTest(name=name, field=field):
                values = target["classes"][name]
                values[field] += 1
                with self.assertRaises(ValueError):
                    packet_summary(metadata, records)
                values[field] -= 1
        target["settings"]["SECONDS"] = 1
        with self.assertRaisesRegex(ValueError, "invalid saturation load"):
            packet_summary(metadata, records)

    def test_zero_saturation_rejects_mixed_mode_memory_arm(self):
        metadata, records = self.zero_saturation_packet()
        for record in records:
            if record["case"] == "buffer-hot-saturation" and record["round"] == 2:
                record["mode"] = "mixed"
                record["config"]["mode"] = "mixed"
                record["run"]["dbs"] = 1
                record["settings"]["BATCH_ENTRIES"] = 4096
                record["classes"] = mixed_classes(
                    record["settings"]["OPS"],
                    ["SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"],
                )
        with self.assertRaisesRegex(ValueError, "invalid memory mode"):
            packet_summary(metadata, records)

    def test_memory_arms_reject_non_memory_mode_across_loads(self):
        for case in ("buffer-hot-paced", "buffer-hot-saturation"):
            with self.subTest(case=case):
                metadata, records = load_packet("final-memory.jsonl.gz")
                for record in records:
                    if record["case"] == case and record["round"] == 1:
                        record["mode"] = "mixed"
                        record["config"]["mode"] = "mixed"
                        record["run"]["dbs"] = 1
                        record["settings"]["BATCH_ENTRIES"] = 4096
                        record["classes"] = mixed_classes(
                            record["settings"]["OPS"],
                            ["SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"],
                        )
                with self.assertRaisesRegex(ValueError, "invalid memory mode"):
                    packet_summary(metadata, records)

    def test_saturation_duration_metadata(self):
        metadata, records = load_packet("final-memory.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        target = next(r for r in records if r["case"] == "buffer-hot-saturation")
        for seconds in (0, metadata["saturation_seconds"] + 1):
            target["settings"]["SECONDS"] = seconds
            with self.assertRaisesRegex(ValueError, "invalid saturation load"):
                packet_summary(metadata, records)
        target["settings"]["SECONDS"] = metadata["saturation_seconds"]
        for invalid in (True, -1, None, 1.5):
            metadata["saturation_seconds"] = invalid
            with self.assertRaisesRegex(ValueError, "invalid saturation_seconds"):
                packet_summary(metadata, records)
        del metadata["saturation_seconds"]
        self.assertTrue(packet_summary(metadata, records))
        target["settings"]["SECONDS"] = 0
        with self.assertRaisesRegex(ValueError, "invalid saturation load"):
            packet_summary(metadata, records)

    def test_replays_applicable_packets(self):
        for name in ("final-mixed.jsonl.gz", "final-memory.jsonl.gz", "final-handoff.jsonl.gz",
                     "memory-tail-extension.jsonl.gz", "final-reopen.jsonl.gz"):
            metadata, records = load_packet(name)
            self.assertTrue(packet_summary(metadata, records), name)

    def test_handoff_default_placement_and_database_count(self):
        metadata, records = load_packet("final-handoff.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        target = next(r for r in records if r["case"] == "same-db-false" and r["arm"] == "B")
        for placement, dbs in (("split", 2), ("hot", 2)):
            with self.subTest(placement=placement, dbs=dbs):
                target["run"]["placement"] = placement
                target["run"]["dbs"] = dbs
                with self.assertRaisesRegex(ValueError, "emitted placement|database count"):
                    packet_summary(metadata, records)

    def test_final_mixed_control_passes_and_swapped_sync_labels_fail(self):
        metadata, records = load_packet("final-mixed.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        for record in records:
            case = record["case"]
            if case.startswith("sync-") and "-entropy-" in case:
                _, sync, rest = case.split("-", 2)
                record["case"] = f"sync-{'true' if sync == 'false' else 'false'}-{rest}"
        with self.assertRaisesRegex(ValueError, "sync label disagrees with settings"):
            packet_summary(metadata, records)

    def test_final_mixed_entropy_labels_bind_settings(self):
        metadata, records = load_packet("final-mixed.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        for record in records:
            case = record["case"]
            if case.startswith("sync-") and "-entropy-" in case:
                sync, entropy = case[len("sync-"):].split("-entropy-", 1)
                record["case"] = f"sync-{sync}-entropy-{'true' if entropy == 'false' else 'false'}"
        with self.assertRaisesRegex(ValueError, "entropy label disagrees with settings"):
            packet_summary(metadata, records)

    def test_final_handoff_writer_sync_labels_bind_settings(self):
        metadata, records = load_packet("final-handoff.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        for record in records:
            case = record["case"]
            for prefix in ("writer-paced-", "writer-"):
                if case.startswith(prefix):
                    sync = case[len(prefix):]
                    record["case"] = prefix + ("true" if sync == "false" else "false")
                    break
        with self.assertRaisesRegex(ValueError, "sync label disagrees with settings"):
            packet_summary(metadata, records)

    def test_rejects_rate_and_duration_on_the_same_record(self):
        metadata, records = load_packet("final-mixed.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        paced = next(r for r in records if r["settings"].get("RATE", 0) > 0)
        paced["settings"]["SECONDS"] = 8
        if "seconds" in paced.get("config", {}):
            paced["config"]["seconds"] = 8
        with self.assertRaisesRegex(ValueError, "mutually exclusive"):
            packet_summary(metadata, records)

    def test_rejects_a_mixed_round_without_its_calibrated_rate(self):
        # The mixed driver always paces a positive calibrated rate over a fixed
        # request count. Dropping the rate in every arm of a round, with or
        # without claiming a duration, keeps the cross-arm settings consistent
        # but must not let the record skip the fixed-count schedule.
        for seconds in (0, 8):
            with self.subTest(seconds=seconds):
                metadata, records = load_packet("final-mixed.jsonl.gz")
                targets = [r for r in records
                           if r.get("round") == 1 and r["case"].startswith("sync-")]
                self.assertTrue(targets)
                for target in targets:
                    target["settings"]["RATE"] = 0
                    target["settings"]["SECONDS"] = seconds
                    config = target.get("config")
                    if config is not None:
                        config["rate"] = 0
                        config["seconds"] = seconds
                with self.assertRaisesRegex(ValueError, "missing mixed pacing rate"):
                    packet_summary(metadata, records)

    def test_rejects_nonpositive_batch_entries(self):
        metadata, records = load_packet("final-mixed.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        target = next(r for r in records if "Batch" in r["classes"])
        target["settings"]["BATCH_ENTRIES"] = 0
        target["classes"]["Batch"]["bytes"] = 0
        with self.assertRaisesRegex(ValueError, "invalid BATCH_ENTRIES"):
            packet_summary(metadata, records)

    def test_rejects_nonpositive_batch_ratio(self):
        metadata, records = load_packet("final-mixed.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        target = next(r for r in records
                      if r.get("round") == 1 and "Batch" in r["classes"])
        target["settings"]["BATCH_RATIO"] = 0
        with self.assertRaisesRegex(ValueError, "invalid BATCH_RATIO"):
            packet_summary(metadata, records)

    def test_rejects_boolean_or_negative_rate_and_duration(self):
        for field, value in (("RATE", -1), ("RATE", True),
                             ("SECONDS", -1), ("SECONDS", True)):
            with self.subTest(field=field, value=value):
                metadata, records = load_packet("final-mixed.jsonl.gz")
                target = next(r for r in records
                              if r.get("round") == 1 and "Batch" in r["classes"])
                target["settings"][field] = value
                with self.assertRaisesRegex(ValueError, f"invalid {field}"):
                    packet_summary(metadata, records)

    def test_ops_must_match_the_recorded_operation_count(self):
        metadata, records = load_packet("final-mixed.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        target = next(r for r in records
                      if r.get("round") == 1 and "Batch" in r["classes"])
        target["settings"]["OPS"] = 128
        with self.assertRaisesRegex(ValueError, "OPS disagrees with the recorded operation count"):
            packet_summary(metadata, records)

    def test_rejects_retained_samples_beyond_the_reservoir(self):
        metadata, records = load_packet("final-memory.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        target = next(r for r in records
                      if r.get("round") == 1 and r["settings"].get("SECONDS", 0))
        read = target["classes"]["Read"]
        # A duration-based stream keeps at most OPS samples; claiming every
        # completion as retained must not qualify a p99.
        read["offered"] = read["completed"] = read["sampled"] = 6_241_451
        with self.assertRaisesRegex(ValueError, "retained samples exceed the reservoir"):
            packet_summary(metadata, records)

    def test_case_name_binds_the_workload_control(self):
        metadata, records = load_packet("final-handoff.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        # The case name selects the primary/control metrics, so exchanging the
        # mixed and writer-only labels must be rejected even though every arm's
        # settings, classes and operations stay internally consistent.
        for record in records:
            if record["case"] == "same-db-false":
                record["case"] = "writer-paced-false"
            elif record["case"] == "writer-paced-false":
                record["case"] = "same-db-false"
        with self.assertRaisesRegex(ValueError, "case name disagrees with settings control"):
            packet_summary(metadata, records)

    def test_case_name_binds_paced_and_saturation_loads(self):
        for packet, first, second in (
                ("final-handoff.jsonl.gz", "writer-false", "writer-paced-false"),
                ("final-handoff.jsonl.gz", "reader-false", "reader-paced-false"),
                ("final-memory.jsonl.gz", "envelope-hot-paced", "envelope-hot-saturation")):
            with self.subTest(first=first):
                metadata, records = load_packet(packet)
                self.assertTrue(packet_summary(metadata, records))
                for record in records:
                    if record["case"] == first:
                        record["case"] = second
                    elif record["case"] == second:
                        record["case"] = first
                with self.assertRaisesRegex(ValueError, "invalid (paced|unpaced|saturation)"):
                    packet_summary(metadata, records)

    def test_memory_case_name_binds_placement(self):
        metadata, records = load_packet("final-memory.jsonl.gz")
        self.assertTrue(packet_summary(metadata, records))
        for record in records:
            if record["case"] == "envelope-hot-saturation":
                record["case"] = "envelope-all-saturation"
            elif record["case"] == "envelope-all-saturation":
                record["case"] = "envelope-hot-saturation"
        with self.assertRaisesRegex(ValueError, "case placement disagrees"):
            packet_summary(metadata, records)

    def test_handoff_primary_matches_recorded_summary(self):
        metadata, records = load_packet("final-handoff.jsonl.gz")
        primary = next(r for r in packet_summary(metadata, records)
                       if (r["case"], r["arm"], r["metric"]) == ("same-db-false", "B", "SmallPut_p99_us"))
        with open(PROFILE / "handoff-summary.csv", newline="") as source:
            recorded = next(r for r in csv.DictReader(source)
                            if (r["case"], r["arm"], r["metric"]) == ("same-db-false", "B", "SmallPut_p99_us"))
        self.assertEqual(primary, recorded)

    def test_named_mixed_and_gauge_cases_bind_mode_and_single_stream_control(self):
        metadata, records = load_packet("final-handoff.jsonl.gz")
        for record in records:
            if record["case"] == "same-db-false" and record["round"] == 1:
                record["mode"] = "memory"
                record["config"]["mode"] = "memory"
                record["run"]["dbs"] = 16
                record["settings"]["BATCH_ENTRIES"] = 64
                record["classes"] = memory_classes(record["settings"]["OPS"])
        with self.assertRaisesRegex(ValueError, "invalid mixed mode"):
            packet_summary(metadata, records)

        metadata, records = load_packet("final-memory.jsonl.gz")
        for record in records:
            if record["case"].startswith("gauge-"):
                record["mode"] = "mixed"
                record["config"]["mode"] = "mixed"
                record["run"]["dbs"] = 1
                record["settings"]["BATCH_ENTRIES"] = 4096
                record["classes"] = mixed_classes(
                    record["settings"]["OPS"],
                    ["SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"],
                )
        with self.assertRaisesRegex(ValueError, "invalid memory mode"):
            packet_summary(metadata, records)

        metadata, records = load_packet("final-mixed.jsonl.gz")
        reader = next(r for r in records if r["case"] == "single-stream" and r["arm"] == "reader")
        replaced = [{**reader, "arm": "writer"} if (r["case"] == "single-stream" and r["arm"] == "writer") else r
                    for r in records]
        with self.assertRaisesRegex(ValueError, "single-stream arm disagrees with settings control"):
            packet_summary(metadata, replaced)

        metadata, records = load_packet("final-handoff.jsonl.gz")
        target = next(r for r in records if r["case"] == "same-db-false" and r["arm"] == "B")
        del target["run"]["placement"]
        target["run"]["dbs"] = 16
        with self.assertRaisesRegex(ValueError, "emitted database count disagrees"):
            packet_summary(metadata, records)

        metadata, records = load_packet("final-reopen.jsonl.gz")
        records[0]["mode"] = "mixed"
        with self.assertRaisesRegex(ValueError, "invalid reopen mode"):
            packet_summary(metadata, records)

    def test_memory_sweep_rejects_non_32_batch_entries(self):
        for zero in (False, True):
            with self.subTest(zero=zero):
                metadata, records = (self.zero_saturation_packet() if zero
                                     else load_packet("final-memory.jsonl.gz"))
                for record in records:
                    if record["case"] == "buffer-hot-saturation":
                        record["settings"]["BATCH_ENTRIES"] = 1
                        batch = record["classes"]["Batch"]
                        batch["bytes"] = batch["completed"] * 272
                with self.assertRaisesRegex(ValueError, "invalid memory sweep BATCH_ENTRIES"):
                    packet_summary(metadata, records)

    def test_suite_level_and_standalone_mode_bindings(self):
        # Suite-level binding catches round-0 calibration records that have no
        # named case prefix (`initial-rate-*`, `paced-capacity-*`).
        metadata, records = load_packet("final-memory.jsonl.gz")
        cal = next(r for r in records if r["case"].startswith("initial-rate-"))
        cal["mode"] = "mixed"
        cal["config"]["mode"] = "mixed"
        cal["run"]["dbs"] = 1
        cal["classes"] = mixed_classes(
            cal["settings"]["OPS"],
            ["SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"],
        )
        with self.assertRaisesRegex(ValueError, "invalid memory mode"):
            packet_summary(metadata, records)

        metadata, records = load_packet("final-mixed.jsonl.gz")
        cal = next(r for r in records if r["case"].startswith("initial-rate-"))
        cal["mode"] = "memory"
        cal["config"]["mode"] = "memory"
        cal["run"]["dbs"] = 16
        cal["classes"] = memory_classes(cal["settings"]["OPS"])
        with self.assertRaisesRegex(ValueError, "invalid mixed mode"):
            packet_summary(metadata, records)

        # Standalone `validate_record` without `meta` still enforces `gauge-*`
        # and named mixed-case modes independently of suite metadata.
        _, records = load_packet("final-memory.jsonl.gz")
        gauge = next(r for r in records if r["case"].startswith("gauge-"))
        gauge["mode"] = "mixed"
        gauge["classes"] = mixed_classes(
            gauge["settings"]["OPS"],
            ["SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"],
        )
        with self.assertRaisesRegex(ValueError, "invalid memory mode"):
            validate_record(gauge)

        _, records = load_packet("final-handoff.jsonl.gz")
        named = next(r for r in records if r["case"] == "same-db-false")
        named["mode"] = "memory"
        named["classes"] = memory_classes(named["settings"]["OPS"])
        with self.assertRaisesRegex(ValueError, "invalid mixed mode"):
            validate_record(named)

    def test_summarize_cli_accepts_memory_packet_and_rejects_mixed_mode_memory_arm(self):
        ok = subprocess.run(
            [sys.executable, "-B", str(PROFILE / "summarize.py"), str(PROFILE / "final-memory.jsonl.gz")],
            text=True, capture_output=True)
        self.assertEqual(ok.returncode, 0, ok.stderr)
        rows = list(csv.DictReader(io.StringIO(ok.stdout)))
        self.assertEqual(len(rows), 256)

        metadata, records = self.zero_saturation_packet()
        for record in records:
            if record["case"] == "buffer-hot-saturation" and record["round"] == 2:
                record["mode"] = "mixed"
                record["config"]["mode"] = "mixed"
                record["run"]["dbs"] = 1
                record["settings"]["BATCH_ENTRIES"] = 4096
                record["classes"] = mixed_classes(
                    record["settings"]["OPS"],
                    ["SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"],
                )
        with tempfile.TemporaryDirectory() as directory:
            bad_packet = Path(directory) / "bad-memory.jsonl.gz"
            with gzip.open(bad_packet, "wt") as out:
                out.write(json.dumps({"metadata": metadata}) + "\n")
                for record in records:
                    out.write(json.dumps(record) + "\n")
            bad = subprocess.run(
                [sys.executable, "-B", str(PROFILE / "summarize.py"), str(bad_packet)],
                text=True, capture_output=True)
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("invalid memory mode", bad.stderr)


if __name__ == "__main__":
    unittest.main()
