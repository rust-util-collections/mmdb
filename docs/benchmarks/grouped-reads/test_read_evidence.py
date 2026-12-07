import csv
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from read_evidence import (OutputReservation, all_request_p99, expected_table_probes,
                           has_cache_evidence, verify_block_reuse)
from summarize import summarize_file

HERE = Path(__file__).resolve().parent
RESULTS = HERE / "results/final"


def copy_packet(directory, name):
    source = RESULTS / name
    target = Path(directory) / "packet.csv"
    shutil.copyfile(source, target)
    shutil.copyfile(source.with_suffix(".metadata.json"), target.with_suffix(".metadata.json"))
    return target


def rewrite_rows(path, mutate):
    with path.open() as f:
        reader = csv.DictReader(f)
        fieldnames, rows = reader.fieldnames, list(reader)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(mutate(rows))


def rewrite_metadata(path, mutate):
    sidecar = path.with_suffix(".metadata.json")
    meta = json.loads(sidecar.read_text())
    mutate(meta)
    sidecar.write_text(json.dumps(meta))


class CacheRegimeTests(unittest.TestCase):
    def test_advisory_eviction_needs_per_request_evidence(self):
        r = dict(regime="device", samples=100, device_requests=0, device_p99_ns=0, storage_bytes=0)
        self.assertFalse(has_cache_evidence(r))
        r.update(storage_bytes=32_768, device_requests=94)
        self.assertFalse(has_cache_evidence(r))
        r.update(device_requests=95, device_p99_ns=1200000)
        self.assertFalse(has_cache_evidence(r))  # 95 requests could not each have read 4 KiB.
        r.update(storage_bytes=95 * 4096)
        self.assertTrue(has_cache_evidence(r))
        r.update(device_requests=101)
        self.assertFalse(has_cache_evidence(r))
        r.update(storage_bytes=0, device_requests=95)
        self.assertFalse(has_cache_evidence(r))

    def test_resident_arms_exclude_storage_reads(self):
        for regime in ["warm", "page"]:
            self.assertTrue(has_cache_evidence(dict(regime=regime, storage_bytes=0)))
            self.assertFalse(has_cache_evidence(dict(regime=regime, storage_bytes=4096)))


class DecisionMetricTests(unittest.TestCase):
    def test_same_complete_trace_with_different_io_subsets(self):
        a = dict(samples=10000, p99_ns=1234, device_requests=9500, device_p99_ns=4000)
        b = dict(samples=10000, p99_ns=1234, device_requests=10000, device_p99_ns=1000)
        self.assertEqual(all_request_p99(a), all_request_p99(b))
        with self.assertRaises(ValueError):
            all_request_p99(dict(a, samples=9999))

    def test_same_scattered_keys_are_probed_once(self):
        row = dict(method="grouped", locality="scattered", fanout=8, samples=1, seed=0)
        # The first eight sampled IDs on a two-row fixture include both 0 and 1.
        self.assertEqual(expected_table_probes(row, dict(rows=2, coalesces_duplicates=True)), 2)
        self.assertEqual(expected_table_probes(row, dict(rows=2, coalesces_duplicates=False)), 8)


    def test_clustered_timing_alone_cannot_prove_block_reuse(self):
        control = dict(blocks=64)
        candidate = dict(blocks=64, locality="clustered", fanout=32)
        with self.assertRaises(ValueError):
            verify_block_reuse(control, candidate)
        candidate.update(blocks=4)
        verify_block_reuse(control, candidate)


class SummarizeCsvTests(unittest.TestCase):
    def test_summarize_rejects_empty_rogue_or_mismatched_schedule(self):
        import csv
        import json
        from pathlib import Path
        import shutil
        import tempfile
        from summarize import summarize_file

        src_csv = Path(__file__).resolve().parent / "results/final/primary.csv"
        src_meta = src_csv.with_suffix(".metadata.json")
        self.assertEqual(len(summarize_file(src_csv)), 1)

        def mutate_and_run(mutate_rows=None, mutate_meta=None):
            with tempfile.TemporaryDirectory() as d:
                dst_csv = Path(d) / "primary.csv"
                dst_meta = dst_csv.with_suffix(".metadata.json")
                shutil.copyfile(src_csv, dst_csv)
                shutil.copyfile(src_meta, dst_meta)
                if mutate_meta is not None:
                    meta = json.loads(dst_meta.read_text())
                    mutate_meta(meta)
                    dst_meta.write_text(json.dumps(meta))
                if mutate_rows is not None:
                    with dst_csv.open() as f:
                        reader = csv.DictReader(f)
                        fieldnames = reader.fieldnames
                        rows = list(reader)
                    rows = mutate_rows(rows)
                    with dst_csv.open("w", newline="") as f:
                        writer = csv.DictWriter(f, fieldnames=fieldnames)
                        writer.writeheader()
                        writer.writerows(rows)
                return summarize_file(dst_csv)

        # Empty CSV must fail instead of succeeding with zero output.
        with self.assertRaises(ValueError):
            mutate_and_run(mutate_rows=lambda rows: [])

        # Extra unrequested arm or round must fail instead of being silently ignored.
        with self.assertRaises(ValueError):
            mutate_and_run(mutate_rows=lambda rows: rows + [{**rows[0], "arm": "rogue"}])
        with self.assertRaises(ValueError):
            mutate_and_run(mutate_rows=lambda rows: rows + [{**rows[0], "round": "6"}])

        # Samples differing from metadata samples_per_run must fail.
        with self.assertRaises(ValueError):
            mutate_and_run(mutate_meta=lambda m: m.update(samples_per_run=500_000))

        # Swapped/wrong method must raise ValueError, not AssertionError.
        def bad_method(rows):
            target = next(r for r in rows if r["pair"] == "AB" and r["round"] == "1" and r["arm"] == "comparison")
            target["method"] = "scalar"
            target["tables"] = next(
                r["tables"] for r in rows if r["pair"] == "AB" and r["round"] == "1" and r["arm"] == "baseline"
            )
            return rows

        with self.assertRaises(ValueError):
            mutate_and_run(mutate_rows=bad_method)


class ScheduleEvidenceTests(unittest.TestCase):
    def assert_packet_fails(self, name, marker, mutate_rows=None, mutate_meta=None):
        with tempfile.TemporaryDirectory() as d:
            path = copy_packet(d, name)
            if mutate_rows is not None:
                rewrite_rows(path, mutate_rows)
            if mutate_meta is not None:
                rewrite_metadata(path, mutate_meta)
            with self.assertRaisesRegex(ValueError, marker):
                summarize_file(path)

    def test_tracked_packets_bind_to_their_recorded_schedules(self):
        expected_lines = {
            "primary.csv": 1,
            "warm.csv": 3,
            "page.csv": 5,
            "device-qualified-cells.csv": 5,
            "device-scattered-32-large.csv": 1,
            "primary-singleton-extended.csv": 1,
            "warm-singleton.csv": 1,
            "page-singleton-clustered-extended.csv": 1,
        }
        for name, count in expected_lines.items():
            with self.subTest(name=name):
                self.assertEqual(len(summarize_file(RESULTS / name)), count)

    def test_primary_cells_must_keep_the_warm_regime(self):
        def relabel(rows):
            for row in rows:
                row["regime"] = "page"
            return rows

        self.assert_packet_fails("primary.csv", "driver matrix/selection cells", mutate_rows=relabel)

    def test_sidecar_rejects_fractional_fanout_and_ambiguous_qualification(self):
        self.assert_packet_fails("warm-singleton.csv", "invalid sidecar fanout",
                                 mutate_meta=lambda m: m.__setitem__("selected_fanout", 1.5))
        def fractional(meta):
            meta["retained_cells"] = [{"locality": "clustered", "fanout": 32.5}]
        self.assert_packet_fails("primary.csv", "invalid sidecar fanout", mutate_meta=fractional)
        def string_qualified(meta):
            meta["selection"]["cells"][0]["qualified"] = "false"
        self.assert_packet_fails("device-qualified-cells.csv", "invalid or duplicate",
                                 mutate_meta=string_qualified)
        def duplicate(meta):
            meta["selection"]["cells"].append(dict(meta["selection"]["cells"][0], qualified=False))
        self.assert_packet_fails("device-qualified-cells.csv", "invalid or duplicate",
                                 mutate_meta=duplicate)

    def test_device_packet_must_retain_every_qualified_cell(self):
        def keep_one(meta):
            retained = False
            for cell in meta["selection"]["cells"]:
                if cell["qualified"]:
                    if retained:
                        cell["qualified"] = False
                    retained = True

        self.assert_packet_fails("device-qualified-cells.csv", "driver matrix/selection cells",
                                 mutate_meta=keep_one)

    def test_device_packet_must_not_omit_qualified_cells_from_the_csv(self):
        # The sidecar still names every qualified cell; dropping rows from the
        # CSV must be rejected rather than silently comparing a subset.
        self.assert_packet_fails("device-qualified-cells.csv", "driver matrix/selection cells",
                                 mutate_rows=lambda rows: rows[:1])

    def test_selection_filters_must_agree_with_the_qualified_cells(self):
        # A sidecar that lists five qualified cells but also narrows the
        # locality/fanout must be rejected instead of intersecting the two
        # declarations and silently publishing one cell.
        def keep_clustered_singleton(rows):
            return [row for row in rows if row["locality"] == "clustered" and row["fanout"] == "1"]

        def narrow_selection(meta):
            meta["selected_locality"] = "clustered"
            meta["selected_fanout"] = 1

        self.assert_packet_fails("device-qualified-cells.csv", "driver matrix/selection cells",
                                 mutate_rows=keep_clustered_singleton,
                                 mutate_meta=narrow_selection)

    def test_conflicting_retained_and_qualified_declarations_must_fail(self):
        # Retaining every matrix cell while the selection qualifies five would
        # otherwise be intersected down to the CSV's five rows, hiding the
        # declared cell that the CSV does not contain.
        def retain_every_matrix_cell(meta):
            meta["retained_cells"] = [
                {"locality": locality, "fanout": fanout}
                for locality in ("clustered", "scattered") for fanout in (1, 8, 32)
            ]

        self.assert_packet_fails("device-qualified-cells.csv",
                                 "retained cells .* disagree with qualified selection cells",
                                 mutate_meta=retain_every_matrix_cell)

    def test_retained_and_qualified_declarations_must_name_the_same_cells(self):
        # Dropping a qualified cell from retained_cells is the mirror case.
        def retain_qualified_minus_one(meta):
            qualified = [cell for cell in meta["selection"]["cells"] if cell["qualified"]]
            meta["retained_cells"] = qualified[:-1]

        self.assert_packet_fails("device-qualified-cells.csv",
                                 "retained cells .* disagree with qualified selection cells",
                                 mutate_meta=retain_qualified_minus_one)

    def test_duplicate_arm_position_must_fail_the_schedule(self):
        def duplicate(rows):
            for row in rows:
                if (row["round"], row["pair"], row["arm"]) == ("1", "AA", "comparison"):
                    row["order"] = "1"
            return rows

        self.assert_packet_fails("primary.csv", "alternating schedule order", mutate_rows=duplicate)

    def test_swapped_arm_positions_must_fail_the_schedule(self):
        def swap(rows):
            for row in rows:
                if (row["round"], row["pair"]) == ("1", "AA"):
                    row["order"] = {"baseline": "2", "comparison": "1"}[row["arm"]]
            return rows

        self.assert_packet_fails("primary.csv", "alternating schedule order", mutate_rows=swap)

    def test_nonpositive_all_request_p99_is_not_a_gain(self):
        def set_p99(value):
            def mutate(rows):
                for row in rows:
                    if (row["round"], row["pair"], row["arm"]) == ("1", "AB", "comparison"):
                        row["p99_ns"] = str(value)
                return rows
            return mutate

        for value in (0, -5):
            with self.subTest(p99_ns=value):
                self.assert_packet_fails("primary.csv", "positive all-request p99_ns",
                                         mutate_rows=set_p99(value))

    def test_zero_block_acquisitions_are_not_measured_work(self):
        def zero_blocks(rows):
            for row in rows:
                if (row["round"], row["pair"], row["arm"]) == ("1", "AB", "comparison"):
                    row["blocks"] = "0"
            return rows

        self.assert_packet_fails("primary.csv", "positive block probes",
                                 mutate_rows=zero_blocks)

    def test_peak_pin_bytes_must_stay_within_the_budget(self):
        def exceed_budget(rows):
            for row in rows:
                if (row["round"], row["pair"], row["arm"]) == ("1", "AB", "comparison"):
                    row["pin_budget"] = str(int(row["peak_pin_bytes"]) - 1)
            return rows

        def negative_pin(rows):
            for row in rows:
                if (row["round"], row["pair"], row["arm"]) == ("1", "AB", "comparison"):
                    row["peak_pin_bytes"] = "-1"
            return rows

        self.assert_packet_fails("primary.csv", "peak_pin_bytes .* outside 0..pin_budget",
                                 mutate_rows=exceed_budget)
        self.assert_packet_fails("primary.csv", "peak_pin_bytes .* outside 0..pin_budget",
                                 mutate_rows=negative_pin)
        def zero_pin(rows):
            rows[0]["peak_pin_bytes"] = "0"
            return rows
        with tempfile.TemporaryDirectory() as d:
            path = copy_packet(d, "primary.csv")
            rewrite_rows(path, zero_pin)
            self.assertEqual(len(summarize_file(path)), 1)

    def test_exactly_at_budget_still_summarizes(self):
        def at_budget(rows):
            for row in rows:
                row["pin_budget"] = row["peak_pin_bytes"]
            return rows

        with tempfile.TemporaryDirectory() as d:
            path = copy_packet(d, "primary.csv")
            rewrite_rows(path, at_budget)
            self.assertEqual(len(summarize_file(path)), 1)


class OutputReservationTests(unittest.TestCase):
    def test_unused_pair_is_reserved_then_published(self):
        with tempfile.TemporaryDirectory() as d:
            output = Path(d) / "run.csv"
            reservation = OutputReservation(output)
            handle = reservation.open_csv()
            handle.write("header\n")
            handle.close()
            reservation.publish_metadata({"matrix": "primary"})
            self.assertEqual(output.read_text(), "header\n")
            self.assertEqual(json.loads(output.with_suffix(".metadata.json").read_text()),
                             {"matrix": "primary"})

    def test_existing_csv_refuses_without_new_provenance(self):
        with tempfile.TemporaryDirectory() as d:
            output = Path(d) / "run.csv"
            sidecar = output.with_suffix(".metadata.json")
            output.write_text("original\n")
            reservation = OutputReservation(output)
            with self.assertRaises(FileExistsError):
                reservation.open_csv()
            reservation.discard()
            self.assertEqual(output.read_text(), "original\n")
            self.assertFalse(sidecar.exists())

    def test_existing_sidecar_removes_only_the_new_csv(self):
        with tempfile.TemporaryDirectory() as d:
            output = Path(d) / "run.csv"
            sidecar = output.with_suffix(".metadata.json")
            sidecar.write_text('{"previous": true}\n')
            reservation = OutputReservation(output)
            handle = reservation.open_csv()
            handle.write("new\n")
            handle.close()
            with self.assertRaises(FileExistsError):
                reservation.publish_metadata({"matrix": "primary"})
            reservation.discard()
            self.assertFalse(output.exists())
            self.assertEqual(sidecar.read_text(), '{"previous": true}\n')

    def test_competing_reservations_keep_one_owner(self):
        with tempfile.TemporaryDirectory() as d:
            output = Path(d) / "run.csv"
            sidecar = output.with_suffix(".metadata.json")
            winner = OutputReservation(output)
            handle = winner.open_csv()
            handle.write("winner\n")
            handle.close()
            loser = OutputReservation(output)
            with self.assertRaises(FileExistsError):
                loser.open_csv()
            loser.discard()
            self.assertEqual(output.read_text(), "winner\n")
            winner.publish_metadata({"matrix": "primary"})
            self.assertTrue(sidecar.exists())

    def test_trials_refuses_existing_output_before_starting_a_child(self):
        with tempfile.TemporaryDirectory() as d:
            output = Path(d) / "primary.csv"
            sidecar = output.with_suffix(".metadata.json")
            output.write_text("original\n")
            result = subprocess.run([
                sys.executable, "-B", str(HERE / "trials.py"), str(Path(d) / "missing-probe"),
                str(Path(d) / "missing-fixture"), str(output),
                "--cpus", "0", "--revision", "HEAD", "--matrix", "primary",
            ], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("File exists", result.stderr)
            self.assertNotIn("CalledProcessError", result.stderr)
            self.assertEqual(output.read_text(), "original\n")
            self.assertFalse(sidecar.exists())

    def test_trials_removes_its_csv_when_setup_fails(self):
        with tempfile.TemporaryDirectory() as d:
            output = Path(d) / "primary.csv"
            sidecar = output.with_suffix(".metadata.json")
            result = subprocess.run([
                sys.executable, "-B", str(HERE / "trials.py"), str(Path(d) / "missing-probe"),
                str(Path(d) / "missing-fixture"), str(output),
                "--cpus", "0", "--revision", "HEAD", "--matrix", "primary",
            ], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(output.exists())
            self.assertFalse(sidecar.exists())
