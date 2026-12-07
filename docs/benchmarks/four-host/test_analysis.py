import csv
import gzip
import io
import json
from pathlib import Path
import re
import tarfile
import tempfile
from statistics import median
import unittest

import analyze
import derive_locks as locks
import retest_reads
import retest_storage
import summarize_engine
from retest_run import Journal
from retest_storage import blocks
from storage_trials import schedule

HERE = Path(__file__).resolve().parent
OBSERVATIONS = HERE / "retest-observations.tar.gz"


def extract_member(member, directory):
    with tarfile.open(OBSERVATIONS, "r:gz") as archive:
        target = Path(directory) / Path(member).name
        target.write_bytes(archive.extractfile(member).read())
        return target


def latency_group(metric, value_for):
    group = {}
    for round_no in range(1, 6):
        for arm in analyze.ARMS:
            analyze.add(group, dict(round=round_no, arm=arm), {metric: value_for(arm)}, True)
    return group


class FourHostChecks(unittest.TestCase):
    def test_volume_requires_each_storage_and_wal_latency(self):
        with tempfile.TemporaryDirectory() as directory:
            path = extract_member("raw/5900x-single-to-raid.jsonl.gz", directory)
            metadata, rows = analyze.packet(path)
            def summarize():
                return analyze.volume_results("5900x-single-to-raid", path,
                                              revision=metadata["engine_revision"])
            self.assertEqual(len(summarize()), 8)
            for case, section, metric in (("wal-sync", "wal", "put_p99_ns"),
                                          ("sst-none-entropy", "sst", "read_p99_ns")):
                row = next(r for r in rows if r["case"] == case and r["arm"] == "B")
                original = row[section][metric]
                for invalid in (None, 0, True, float("nan")):
                    row[section][metric] = invalid
                    with gzip.open(path, "wt") as output:
                        print(json.dumps({"metadata": metadata}), file=output)
                        for record in rows:
                            print(json.dumps(record), file=output)
                    with self.assertRaisesRegex(ValueError, f"invalid .* {metric}"):
                        summarize()
                row[section][metric] = original

    def test_shared_view_metrics_must_agree_with_original_child_output(self):
        raw = "wal puts=10000 put_p99_ns=150 puts_us=5000 fence_us=2\nverified rows=10000\n"
        row = dict(work_id="unique", arguments=["wal", "sync", "42"], raw=raw,
                   wal=dict(puts=10000, put_p99_ns=150, puts_us=5000, fence_us=2),
                   verified={"rows":10000}, volume="reference")
        self.assertNotIn("volume", analyze.measured_payload(row))
        row["wal"]["put_p99_ns"] *= 1000
        with self.assertRaisesRegex(ValueError, "parsed counters differ"):
            analyze.measured_payload(row)

    def test_loss_of_evidence_does_not_require_an_opposite_median(self):
        def example(aa):
            records = {}
            for i in range(1, 6):
                for arm, latency in (("A1",100), ("A2",aa), ("AB1",100), ("B",75)):
                    analyze.add(records, dict(round=i, arm=arm), {"read_p99_ns":latency})
            return analyze.paired("host", "read", records)
        with tempfile.TemporaryDirectory() as where:
            directory = Path(where)
            analyze.write_csv(directory / "paired.csv", analyze.PAIRED_FIELDS, example(101))
            changed, = list(analyze.compare_to_baseline(example(150), directory))
            self.assertEqual(changed[5], 0.0)
            self.assertEqual(changed[-2:], ("inside-control-spread", "decision-changed"))

    def test_terminal_clock_includes_both_foreground_and_explicit_compaction(self):
        prefix = ("run seconds=8 compaction_output_bytes=100\n"
                  "class op=SmallPut sampled=10000 bytes=1048576 service_p99_us=2 issue_delay_p99_us=3\n")
        def measured(end):
            return {"raw":prefix + f"drain micros=1000000 terminal_us={end} "
                    "output_bytes=20 total_compaction_bytes=120 final_l0=0 final_immutables=0 sst_bytes=500\n"}
        with self.assertRaisesRegex(ValueError, "post-window compact state"):
            analyze.drain_metrics(measured(8500000), {})
        short = measured(9000000)
        short["raw"] = short["raw"].replace("total_compaction_bytes=120", "total_compaction_bytes=100")
        with self.assertRaisesRegex(ValueError, "post-window compact state"):
            analyze.drain_metrics(short, {})
        metrics = {}
        analyze.drain_metrics(measured(9000000), metrics)
        self.assertAlmostEqual(metrics["through_compact_MiB_s"], 1 / 9)

    def test_checkpoint_retries_the_whole_failed_block_and_rejects_drift(self):
        with tempfile.TemporaryDirectory() as where:
            folder = Path(where)
            with Journal(folder, {"binary":"v1"}) as j:
                self.assertEqual(j.block("aa", [1,2], lambda:[10,11]), [10,11])
                with self.assertRaisesRegex(RuntimeError, "interrupted"):
                    j.block("ab", [3,4], lambda: (_ for _ in ()).throw(RuntimeError("interrupted")))
                with self.assertRaises(RuntimeError):
                    with Journal(folder, {"binary":"v1"}):
                        self.fail("a concurrent writer entered the same journal")
            with Journal(folder, {"binary":"v1"}) as j:
                self.assertEqual(j.block("aa", [1,2], lambda:self.fail("re-executed a completed pair")), [10,11])
                self.assertEqual(j.block("ab", [3,4], lambda:[12,13]), [12,13])
            with Journal(folder, {"binary":"v1"}) as j:
                with self.assertRaisesRegex(ValueError, "mismatched checkpoint"):
                    j.block("aa", [1,3], lambda:[1,3])
            with self.assertRaisesRegex(ValueError, "identity differs"):
                with Journal(folder, {"binary":"v2"}):
                    self.fail("resumed another binary")
            self.assertEqual(len(list((folder/"attempts").glob("*.failed.json"))), 1)

    def test_dual_volume_views_keep_distinct_controls_and_reduce_process_count(self):
        schedule_rows = list(blocks(["single", "dual"], "dual", "standard"))
        self.assertEqual(sum(len(work) for _,_,work in schedule_rows), 130)
        views = {}
        for i, block, jobs in schedule_rows:
            for pos, job in enumerate(jobs):
                for packet, (case, arm) in job["views"].items():
                    key = (packet,i,case,arm)
                    self.assertNotIn(key, views)
                    views[key] = (block,pos)
        for i in range(1,6):
            for case in ("sst-none-entropy","wal-sync"):
                ids = [views["volume-pairs.jsonl.gz",i,case,arm] for arm in ("A1","A2","AB1","B")]
                self.assertEqual(len(set(ids)), 4)
        self.assertEqual(sum(len(j) for _,_,j in blocks(["single"], "single", "version")), 20)

    def test_reopen_checks_actual_pool_against_requested_geometry(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "reopen.jsonl.gz"
            with gzip.open(path, "wt") as f:
                print(json.dumps({"metadata": {}}), file=f)
                for i in range(1, 6):
                    for ro in (False, True):
                        seed = 20261126 + i
                        params = dict(OPS=100000, PREPARE_MIB=64, BUFFER_MIB=6, IMMUTABLES=4,
                                      POOL_MIB=64, READ_ONLY=str(ro).lower(), SEED=seed)
                        raw = (f"config seed={seed} pool_mib=256\n"
                               "reopen rows=100000 wal_bytes=17203612 open_us=1 open_peak_kib=1000")
                        print(json.dumps(dict(round=i, read_only=ro, settings=params, raw=raw)), file=f)
            with self.assertRaisesRegex(ValueError, "wrong cache pool"):
                analyze.reopen_results("host", path)

    def test_paired_gain_uses_independent_ab_reference(self):
        group = {}
        for i in range(1, 6):
            for arm, ns in (("A1", 100), ("A2", 110), ("AB1", 200), ("B", 160)):
                analyze.add(group, dict(round=i, arm=arm), {"read_p99_ns": ns}, i != 2 or arm != "A2")
        row = dict(zip(analyze.PAIRED_FIELDS, analyze.paired("host", "read", group)[0]))
        self.assertEqual(row["gain_pct"], 20)
        self.assertEqual(row["max_aa_pct"], 10)
        self.assertEqual(row["eligible_pairs"], 4)
        del group[2, "A1"]
        with self.assertRaises(ValueError):
            analyze.paired("host", "read", group)

    def test_io_accounting_alone_cannot_accept_zfs_device(self):
        with tempfile.TemporaryDirectory() as d:
            folder = Path(d)
            probe = folder / "device.csv"
            with probe.open("w") as f:
                csv.writer(f).writerow(["storage_bytes"])
            probe.with_suffix(".metadata.json").write_text(json.dumps(
                dict(build_revision=analyze.REVISION, rows=1048576)))
            (folder / "device-qualification.json").write_text(json.dumps(
                dict(accepted_device_cell=False, physical_device_read_bytes=[0]*4)))
            with self.assertRaisesRegex(ValueError, "corroborating physical I/O"):
                analyze.read_results("9950x-zfs", probe, "device")

    def test_seed_and_work_checked_for_each_codec_and_wal_arm(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "storage.jsonl.gz"
            data = []
            for i, seed, case, arm, argv in schedule("both"):
                row = dict(round=i, seed=seed, case=case, arm=arm, arguments=argv)
                if case == "wal":
                    row.update(verified={"rows": 10000}, wal=dict(puts=10000, put_p99_ns=12,
                                                                  puts_us=20, fence_us=1))
                else:
                    row["sst"] = dict(rows=262144,lookups=40000,files=1,sst_bytes=10,
                                      allocated_bytes=20,ingest_us=4,scan_us=5,read_p99_ns=6,
                                      process_read_bytes=0,device_read_sectors=0)
                data.append(row)
            def save():
                with gzip.open(path, "wt") as f:
                    print(json.dumps(dict(metadata=dict(engine_revision=analyze.REVISION))), file=f)
                    for row in data:
                        print(json.dumps(row), file=f)
            save()
            paired, desc = analyze.storage_results("host", path)
            self.assertEqual(len(paired), 10)
            self.assertEqual(len(desc), 6)
            sst = next(row["sst"] for row in data if row["case"] != "wal")
            sst["read_p99_ns"] = None
            save()
            with self.assertRaisesRegex(ValueError, "invalid storage read_p99_ns"):
                analyze.storage_results("host", path)
            sst["read_p99_ns"] = 6
            wal = next(row for row in data if row["case"] == "wal")
            for bad in (0, -1, float("inf"), float("nan"), True):
                wal["wal"]["put_p99_ns"] = bad
                save()
                with self.assertRaisesRegex(ValueError, "invalid WAL put_p99_ns"):
                    analyze.storage_results("host", path)
            wal["wal"]["put_p99_ns"] = 12
            data[0]["seed"] += 1
            save()
            with self.assertRaisesRegex(ValueError, "seed mismatch"):
                analyze.storage_results("host", path)


class DeviceNameGrammarTests(unittest.TestCase):
    def test_storage_child_table_matches_the_driver_expression(self):
        # The Rust child keeps the device-name rules in
        # storage/src/main.rs; evaluate the same table against the driver's
        # expression so a drift in either grammar is visible here.
        source = (HERE / "storage" / "src" / "main.rs").read_text()
        cases = re.findall(r'\("([^"]*)", (true|false)\)', source)
        self.assertTrue(cases)
        for name, verdict in cases:
            with self.subTest(name=name):
                self.assertEqual(
                    bool(re.fullmatch(retest_storage.DEVICE_NAME, name)),
                    verdict == "true",
                    name,
                )


class FrozenLockTests(unittest.TestCase):
    def test_storage_lock_changes_only_the_local_engine_version(self):
        original = gzip.decompress((Path(__file__).parent / 'storage.lock.gz').read_bytes())
        derived = locks.derive(original, '5.0.1')
        old_blocks = original.decode().split(locks.PACKAGE)[1:]
        new_blocks = derived.decode().split(locks.PACKAGE)[1:]
        changed = [(before, after) for before, after in zip(old_blocks, new_blocks) if before != after]
        self.assertEqual(len(old_blocks), len(new_blocks))
        self.assertEqual(len(changed), 1)
        before, after = changed[0]
        self.assertEqual(locks.package_fields(before), dict(name='mmdb', version='5.0.0'))
        self.assertEqual(after, before.replace('version = "5.0.0"', 'version = "5.0.1"'))


class AppleM5EngineSummaryTests(unittest.TestCase):
    def test_rejects_mislabeled_arms_round_drift_and_child_config_mismatch(self):
        import importlib.util
        import io

        spec = importlib.util.spec_from_file_location(
            "summarize_engine",
            Path(__file__).resolve().parents[1] / "apple-m5/summarize_engine.py",
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        src = Path(__file__).resolve().parents[1] / "apple-m5/engine/handoff-async-1-5.jsonl.gz"
        with gzip.open(src, "rt") as f:
            header = json.loads(next(f))
            base_rows = [json.loads(line) for line in f]

        def run_packet(mutator):
            rows = json.loads(json.dumps(base_rows))
            hdr = json.loads(json.dumps(header))
            mutator(hdr, rows)
            with tempfile.TemporaryDirectory() as d:
                pkt = Path(d) / "trial.jsonl.gz"
                with gzip.open(pkt, "wt") as out:
                    print(json.dumps(hdr), file=out)
                    for r in rows:
                        print(json.dumps(r), file=out)
                buf = io.StringIO()
                mod.summarize(pkt, csv.writer(buf, lineterminator="\n"))
                return buf.getvalue()

        self.assertIn("handoff-false", run_packet(lambda h, rs: None))

        def swap_ab_arms(hdr, rows):
            for r in rows:
                if r["round"] == 1 and r["arm"] in ("AB1", "B"):
                    r["arm"] = "B" if r["arm"] == "AB1" else "AB1"

        with self.assertRaises(ValueError):
            run_packet(swap_ab_arms)

        def tamper_child_seed(hdr, rows):
            target = next(r for r in rows if r["round"] == 1 and r["arm"] == "B")
            target["raw"] = target["raw"].replace("seed=20261127", "seed=99999999")

        with self.assertRaises(ValueError):
            run_packet(tamper_child_seed)

        def shift_round_index(hdr, rows):
            for r in rows:
                if r["round"] == 5:
                    r["round"] = 6
                    r["settings"]["SEED"] = hdr["metadata"]["seed_base"] + 6
                    r["raw"] = r["raw"].replace("seed=20261131", f"seed={hdr['metadata']['seed_base'] + 6}")

        with self.assertRaises(ValueError):
            run_packet(shift_round_index)


class GroupedReadOrderTests(unittest.TestCase):
    """F27: producer arm order, positive p99 and positive block acquisitions."""

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.folder = Path(self.temporary.name)
        self.csv = extract_member("raw/5900x-raid/grouped/warm.csv", self.folder)
        self.metadata_path = extract_member("raw/5900x-raid/grouped/warm.metadata.json", self.folder)
        self.metadata = json.loads(self.metadata_path.read_text())

    def read(self, path):
        return analyze.read_results("5900x-raid", path, "warm", revision=self.metadata["build_revision"])

    def copy_with(self, name, mutate):
        with self.csv.open() as source:
            rows = list(csv.DictReader(source))
        fields = list(rows[0])
        mutate(rows)
        directory = self.folder / name
        directory.mkdir()
        path = directory / "warm.csv"
        with path.open("w", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=fields, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        (directory / "warm.metadata.json").write_text(self.metadata_path.read_text())
        return path

    def test_original_output_is_retained(self):
        with self.csv.open() as source:
            rows = list(csv.DictReader(source))
        baseline = self.read(self.csv)
        self.assertEqual(len(baseline[0]), 2)
        # Independent oracle: the AB reference p99 is the median of the
        # baseline arm's recorded nanosecond p99 values, in microseconds.
        expected_us = median(int(row["p99_ns"]) for row in rows
                             if row["pair"] == "AB" and row["arm"] == "baseline") / 1000
        request = next(row for row in baseline[0] if row[2] == "request_p99_us")
        self.assertAlmostEqual(request[3], expected_us, places=4)
        self.assertEqual(self.read(self.csv), baseline)

    def test_duplicate_order_is_rejected(self):
        def mutate(rows):
            row = next(r for r in rows
                       if int(r["round"]) == 1 and r["pair"] == "AA" and r["arm"] == "comparison")
            # AA round 1 puts baseline first; the comparison cannot reuse it.
            row["order"] = "1"
        with self.assertRaisesRegex(ValueError, "duplicate arm order"):
            self.read(self.copy_with("duplicate", mutate))

    def test_wrong_order_is_rejected(self):
        def mutate(rows):
            row = next(r for r in rows
                       if int(r["round"]) == 1 and r["pair"] == "AB" and r["arm"] == "baseline")
            row["order"] = "3"
        with self.assertRaisesRegex(ValueError, "wrong arm order"):
            self.read(self.copy_with("wrong-order", mutate))

    def test_grouped_order_matches_the_producer_schedule(self):
        # The analyzer reproduces the driver's alternating arm order; bind the
        # copy to the producer so a schedule change cannot go unnoticed.
        produced = {}
        for round_no, pair, _, arms in retest_reads.schedule():
            for order, (arm, _) in enumerate(arms, 1):
                produced[(round_no, pair, arm)] = order
        self.assertEqual(len(produced), 20)
        for (round_no, pair, arm), order in produced.items():
            self.assertEqual(analyze.grouped_order(round_no, pair, arm), order)

    def test_negative_candidate_latency_is_rejected(self):
        def mutate(rows):
            row = next(r for r in rows
                       if int(r["round"]) == 1 and r["pair"] == "AB" and r["arm"] == "comparison")
            row["p99_ns"] = "-1"
        with self.assertRaisesRegex(ValueError, "nonpositive request p99"):
            self.read(self.copy_with("latency", mutate))

    def test_zero_block_acquisitions_are_rejected(self):
        def mutate(rows):
            row = next(r for r in rows
                       if int(r["round"]) == 1 and r["pair"] == "AB" and r["arm"] == "comparison")
            row["blocks"] = "0"
        with self.assertRaisesRegex(ValueError, "block acquisitions"):
            self.read(self.copy_with("blocks", mutate))

    def test_negative_peak_pin_is_rejected(self):
        def mutate(rows):
            next(r for r in rows if int(r["round"]) == 1)["peak_pin_bytes"] = "-1"
        with self.assertRaisesRegex(ValueError, r"pin measurement outside 0\.\.pin_budget"):
            self.read(self.copy_with("pin_negative", mutate))

    def test_zero_peak_pin_is_accepted(self):
        def mutate(rows):
            next(r for r in rows if int(r["round"]) == 1)["peak_pin_bytes"] = "0"
        self.assertEqual(len(self.read(self.copy_with("pin_zero", mutate))[0]), 2)


class PairedLatencyTests(unittest.TestCase):
    """F27: reject bad decision latencies and unpaced-only zero issue delay."""

    def test_request_and_service_p99_must_be_positive(self):
        for metric in ("request_p99_us", "smallput_service_p99_us"):
            for arm in ("A2", "AB1", "B"):
                with self.subTest(metric=metric, arm=arm):
                    with self.assertRaisesRegex(ValueError, metric):
                        analyze.paired("host", "case", latency_group(
                            metric, lambda name: -1 if name == arm else 100))
            for bad in (0, float("nan"), float("inf"), float("-inf")):
                with self.subTest(metric=metric, bad=bad):
                    with self.assertRaisesRegex(ValueError, metric):
                        analyze.paired("host", "case", latency_group(
                            metric, lambda name: bad if name == "B" else 100))

    def test_missing_arm_does_not_hide_an_invalid_measurement(self):
        # An under-sampled arm reports None for its service p99. That must not
        # suppress validation of a negative value measured in another arm.
        group = {}
        for round_no in range(1, 6):
            for arm in analyze.ARMS:
                value = {("A1", 1): None, ("A2", 1): -1}.get((arm, round_no), 100)
                analyze.add(group, dict(round=round_no, arm=arm),
                            {"smallput_service_p99_us": value}, True)
        with self.assertRaisesRegex(ValueError, "smallput_service_p99_us"):
            analyze.paired("host", "case", group)

        # A genuine under-sampled arm still suppresses the incomplete metric.
        group = {}
        for round_no in range(1, 6):
            for arm in analyze.ARMS:
                value = None if (arm, round_no) == ("A1", 1) else 100
                analyze.add(group, dict(round=round_no, arm=arm),
                            {"smallput_service_p99_us": value}, True)
        self.assertEqual(analyze.paired("host", "case", group), [])

    def test_storage_and_wal_p99_ns_must_be_positive(self):
        # The storage and volume readers feed raw nanosecond p99 metrics
        # straight into paired(), so they need the same positivity check.
        for metric in ("read_p99_ns", "put_p99_ns"):
            for bad in (-1, 0, float("nan"), float("inf")):
                with self.subTest(metric=metric, bad=bad):
                    with self.assertRaisesRegex(ValueError, metric):
                        analyze.paired("host", "case", latency_group(
                            metric, lambda name: bad if name == "B" else 100))
            result = analyze.paired("host", "case", latency_group(metric, lambda name: 100))
            self.assertTrue(any(row[2] == metric for row in result))

    def test_issue_delay_must_be_finite_and_nonnegative(self):
        for bad in (-1, float("nan"), float("inf")):
            with self.subTest(bad=bad):
                with self.assertRaisesRegex(ValueError, analyze.ISSUE_DELAY):
                    analyze.paired("host", "case", latency_group(
                        analyze.ISSUE_DELAY, lambda name: bad if name == "B" else 0))
        result = analyze.paired("host", "case", latency_group(analyze.ISSUE_DELAY, lambda name: 0))
        row = dict(zip(analyze.PAIRED_FIELDS,
                       next(r for r in result if r[2] == analyze.ISSUE_DELAY)))
        self.assertEqual((row["reference"], row["candidate"]), (0.0, 0.0))

    def test_zero_diagnostic_counters_are_preserved(self):
        result = analyze.paired("host", "case", latency_group("final_l0", lambda name: 0))
        row = dict(zip(analyze.PAIRED_FIELDS, next(r for r in result if r[2] == "final_l0")))
        self.assertEqual((row["reference"], row["candidate"]), (0.0, 0.0))

    def test_apple_and_l0_latencies_require_positive_measurements(self):
        for metric in ("smallput_p99_us", "read_p99_us", "write_p99_us"):
            for bad in (-1, 0, float("nan"), float("inf")):
                with self.subTest(metric=metric, bad=bad):
                    with self.assertRaisesRegex(ValueError, metric):
                        analyze.paired("host", "case", latency_group(
                            metric, lambda name: bad if name == "B" else 100))

    def test_tracked_apple_handoff_negative_smallput_is_rejected(self):
        source = HERE.parent / "apple-m5/engine/handoff-async-1-5.jsonl.gz"
        with gzip.open(source, "rt") as packet:
            header = json.loads(next(packet))
            rows = [json.loads(line) for line in packet]
        for row in rows:
            if row["round"] == 1 and row["arm"] == "B":
                row["raw"] = re.sub(r"(class op=SmallPut[^\n]*arrival_p99_us=)[0-9.]+",
                                    r"\g<1>-1", row["raw"])
                break
        with tempfile.TemporaryDirectory() as directory:
            copied = Path(directory) / "handoff.jsonl.gz"
            with gzip.open(copied, "wt") as output:
                print(json.dumps(header), file=output)
                for row in rows:
                    print(json.dumps(row), file=output)
            with self.assertRaisesRegex(ValueError, "arrival p99"):
                summarize_engine.summarize(copied, csv.writer(io.StringIO(), lineterminator="\n"))


class MemoryIssueDelayTests(unittest.TestCase):
    """F27: the tracked 5900x-raid all-saturation arms have zero issue delay."""

    def test_zero_delay_is_accepted_and_every_arm_is_zero(self):
        with tempfile.TemporaryDirectory() as directory:
            path = extract_member("raw/5900x-raid/memory.jsonl.gz", Path(directory))
            _, rows = analyze.packet(path)
            measured = [row for row in rows if row["case"] == "all-saturation"]
            self.assertEqual(len(measured), 20)
            for row in measured:
                values, _ = analyze.observation(row)
                analyze.drain_metrics(row, values)
                self.assertEqual(values["smallput_issue_delay_p99_us"], 0)
                self.assertGreater(values["smallput_service_p99_us"], 0)
            pairs, _ = analyze.shard_results("5900x-raid", path, drain=True)
            item = next(r for r in pairs
                        if r[1] == "shards-all-saturation" and r[2] == analyze.ISSUE_DELAY)
            summary = dict(zip(analyze.PAIRED_FIELDS, item))
            self.assertEqual((summary["reference"], summary["candidate"]), (0.0, 0.0))
            self.assertEqual(summary["gain_pct"], "")
            self.assertEqual(summary["eligible_pairs"], 5)


if __name__ == "__main__":
    unittest.main()
