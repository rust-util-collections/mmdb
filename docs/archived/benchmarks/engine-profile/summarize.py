"""Validate complete engine_profile trials and summarize paired outcomes as CSV."""
import argparse
from collections import defaultdict
import csv
import gzip
import json
from statistics import median
import sys

from paced_load import load_kept, validate_class_counters


MEMORY_ARMS = {"buffer": [(4, 16), (1, 16), (2, 16)], "envelope": [(4, 6), (1, 15), (2, 10)]}
PUT_BYTES = 16 + 128
BATCH_ENTRY_BYTES = 16 + 256
DEFAULT_MIXED_BATCH_RATIO = 128
DEFAULT_MIXED_BATCH_ENTRIES = 4096
DEFAULT_MEMORY_BATCH_ENTRIES = 64


def require(condition, message):
    if not condition:
        raise ValueError(message)


def expected_pairs(suite):
    if suite == "memory-tail":
        return {f"envelope-{placement}-paced": {"q2-b10"} for placement in ("hot", "all")}
    if suite == "handoff":
        return {f"{case}-{sync}": {"B"} for case in ("same-db", "writer", "reader", "writer-paced", "reader-paced")
                for sync in ("false", "true")}
    if suite == "mixed":
        return {f"sync-{sync}-entropy-{entropy}": {"split"}
                for sync in ("false", "true") for entropy in ("false", "true")}
    if suite == "memory":
        return {f"{sweep}-{placement}-{load}": {f"q{q}-b{b}" for q, b in configs[1:]}
                for sweep, configs in MEMORY_ARMS.items() for placement in ("hot", "all")
                for load in ("paced", "saturation")}
    raise ValueError(f"unknown paired suite {suite!r}")


def sample_count(record, values):
    if "sampled" in values:
        return values["sampled"]
    # Earlier fixed-count profiles retained every successful latency.
    require(record["settings"].get("SECONDS", 0) == 0, "missing saturation reservoir size")
    return values["completed"]


def metrics(record):
    run = record["run"]
    classes = record["classes"]
    logical_bytes = sum(c["bytes"] for c in classes.values())
    data = {
        "peak_kib": run["peak_kib"],
        "user_bytes_s": logical_bytes / run["seconds"],
        "compaction_bytes": run["compaction_output_bytes"],
        "sst_output_per_logical_byte": run["compaction_output_bytes"] / logical_bytes if logical_bytes else None,
    }
    for op, c in classes.items():
        # A fixed-duration stream can complete more calls than its bounded
        # reservoir retains. The decision uses the actual percentile sample.
        data[op + "_p99_us"] = c["arrival_p99_us"] if sample_count(record, c) >= 10_000 else None
        data[op + "_ops_s"] = c["completed"] / run["seconds"]
        data[op + "_outstanding_half"] = c["outstanding_half"]
        data[op + "_outstanding_end"] = c["outstanding_end"]
    return data


def fixed_count_schedule(record):
    """Derive each stream's completions and logical bytes for a fixed request count."""
    settings = record["settings"]
    ops = settings["OPS"]
    control = settings.get("CONTROL", "mixed")
    if control == "reader":
        return {"Read": (ops, 0)}
    if control == "writer":
        return {"SmallPut": (ops, ops * PUT_BYTES)}
    if record["mode"] == "memory":
        entries = settings.get("BATCH_ENTRIES", DEFAULT_MEMORY_BATCH_ENTRIES)
        batches = 16 * ops
        return {"SmallPut": (ops, ops * PUT_BYTES),
                "Batch": (batches, batches * entries * BATCH_ENTRY_BYTES),
                "Read": (ops, 0)}
    ratio = settings.get("BATCH_RATIO", DEFAULT_MIXED_BATCH_RATIO)
    entries = settings.get("BATCH_ENTRIES", DEFAULT_MIXED_BATCH_ENTRIES)
    batches = (ops + ratio - 1) // ratio
    return {"SmallPut": (ops, ops * PUT_BYTES),
            "Batch": (batches, batches * entries * BATCH_ENTRY_BYTES),
            "Read": (ops, 0), "FreshSnapshot": (ops, 0), "HeldSnapshot": (ops, 0)}


def per_call_bytes(record, operation):
    """Logical bytes the producer attributes to one completed call."""
    if operation == "SmallPut":
        return PUT_BYTES
    if operation == "Batch":
        default = (DEFAULT_MEMORY_BATCH_ENTRIES if record["mode"] == "memory"
                   else DEFAULT_MIXED_BATCH_ENTRIES)
        return record["settings"].get("BATCH_ENTRIES", default) * BATCH_ENTRY_BYTES
    return 0


def require_nonnegative_int(value, name, case):
    require(isinstance(value, int) and not isinstance(value, bool) and value >= 0,
            f"invalid {name} in {case}")


def require_positive_int(value, name, case):
    require(isinstance(value, int) and not isinstance(value, bool) and value > 0,
            f"invalid {name} in {case}")


def case_control(record):
    """The workload control a measured case name encodes, if any."""
    case = record["case"]
    if case.startswith("same-db-") or (case.startswith("sync-") and "-entropy-" in case):
        return "mixed"
    if case.startswith(("writer-paced-", "writer-")):
        return "writer"
    if case.startswith(("reader-paced-", "reader-")):
        return "reader"
    return None


def validate_record(record, check_schedule=True, meta=None):
    case = record["case"]
    require(record["run"]["seconds"] > 0, f"invalid duration in {case}")
    require(record["run"]["peak_kib"] > 0, f"missing measured process peak RSS in {case}")
    settings = record["settings"]
    classes = record["classes"]
    control = settings.get("CONTROL", "mixed")
    if meta is not None:
        suite = meta.get("suite")
        if suite in ("memory", "memory-tail"):
            require(record["mode"] == "memory", f"invalid memory mode in {case}")
        elif suite in ("mixed", "handoff"):
            require(record["mode"] == "mixed", f"invalid mixed mode in {case}")
    # The verdict uses the case name to pick its primary and control metrics,
    # so the name must describe the workload the settings actually ran.
    named = case_control(record)
    if named is not None:
        require(control == named,
                f"case name disagrees with settings control in {case}")
        require(record["mode"] == "mixed", f"invalid mixed mode in {case}")
    if case == "single-stream":
        require(record["mode"] == "mixed", f"invalid mixed mode in {case}")
        require(record["arm"] in ("reader", "writer") and control == record["arm"],
                f"single-stream arm disagrees with settings control in {case}")
    if case.startswith("same-db-"):
        require(settings.get("PLACEMENT", "hot") == "hot",
                f"same-db case requires hot placement in {case}")
    # The producer rejects a rate and a duration in the same run
    # (`benches/engine_profile/main.rs`), so a record that sets both is not a
    # real measurement. Enforcing it here stops a paced, fixed-count trace
    # from masquerading as duration-based and skipping the schedule check.
    rate = settings.get("RATE", 0)
    seconds = settings.get("SECONDS", 0)
    require_nonnegative_int(rate, "RATE", case)
    require_nonnegative_int(seconds, "SECONDS", case)
    require(rate == 0 or seconds == 0,
            f"RATE and SECONDS are mutually exclusive in {case}")
    # The mixed suite paces a fixed request count: `run.py` supplies a positive
    # calibrated RATE and no SECONDS for every named mixed case. Dropping the
    # rate to zero and claiming a duration would otherwise skip the fixed-count
    # schedule check below.
    if named == "mixed":
        require(rate > 0, f"missing mixed pacing rate in {case}")
        require(seconds == 0,
                f"mixed cases run a fixed count, not a duration, in {case}")
    if case.startswith("gauge-"):
        require(record["mode"] == "memory", f"invalid memory mode in {case}")
    if case.startswith(("buffer-", "envelope-")):
        parts = case.split("-")
        require(len(parts) == 3 and parts[1] in ("hot", "all")
                and settings.get("PLACEMENT") == parts[1],
                f"case placement disagrees with settings in {case}")
        require(control == "mixed", f"invalid memory control in {case}")
        require(record["mode"] == "memory", f"invalid memory mode in {case}")
    if case.startswith(("writer-paced-", "reader-paced-")) or (
            case.startswith(("buffer-", "envelope-")) and case.endswith("-paced")):
        require(rate > 0 and seconds == 0, f"invalid paced load in {case}")
    elif case.startswith(("writer-", "reader-")):
        require(rate == 0 and seconds == 0, f"invalid unpaced control in {case}")
    elif case.startswith(("buffer-", "envelope-")) and case.endswith("-saturation"):
        saturation_seconds = None
        if meta is not None and "saturation_seconds" in meta:
            saturation_seconds = meta["saturation_seconds"]
            require_nonnegative_int(saturation_seconds, "saturation_seconds", case)
        require(rate == 0 and (
            seconds == saturation_seconds if saturation_seconds is not None else seconds > 0
        ), f"invalid saturation load in {case}")
    ops = settings.get("OPS")
    require(isinstance(ops, int) and not isinstance(ops, bool) and ops > 0,
            f"invalid OPS in {record['case']}")
    if meta is not None and meta.get("operations") is not None:
        require(ops == meta["operations"],
                f"OPS disagrees with the recorded operation count in {record['case']}")
    # A batch stream is built with a positive entry count and ratio
    # (`benches/engine_profile/concurrent.rs`); zero entries would credit
    # completed batches with no work and inflate logical throughput.
    if "Batch" in classes:
        entries = settings.get(
            "BATCH_ENTRIES",
            DEFAULT_MEMORY_BATCH_ENTRIES if record["mode"] == "memory"
            else DEFAULT_MIXED_BATCH_ENTRIES)
        require_positive_int(entries, "BATCH_ENTRIES", record["case"])
        if meta is not None and meta.get("suite") in ("memory", "memory-tail"):
            require(entries == 32, f"invalid memory sweep BATCH_ENTRIES in {case}")
        if record["mode"] != "memory":
            ratio = settings.get("BATCH_RATIO", DEFAULT_MIXED_BATCH_RATIO)
            require_positive_int(ratio, "BATCH_RATIO", record["case"])
    if control == "reader":
        expected = {"Read"}
    elif control == "writer":
        expected = {"SmallPut"}
    elif record["mode"] == "memory":
        expected = {"SmallPut", "Batch", "Read"}
    else:
        expected = {"SmallPut", "Batch", "Read", "FreshSnapshot", "HeldSnapshot"}
    require(set(classes) == expected, f"missing or unexpected classes in {record['case']}")
    for op, c in classes.items():
        validate_class_counters(op, c)
        require(c["offered"] == c["completed"] > 0 and c["rejected"] == 0
                and 0 < sample_count(record, c) <= c["completed"], f"incomplete {record['case']} {op}")
        # The producer sizes each duration-based reservoir at OPS slots per
        # stream (16 Batch streams in memory mode); a larger retained sample
        # cannot come from that producer.
        if seconds > 0:
            reservoir = ops * (16 if record["mode"] == "memory" and op == "Batch" else 1)
            require(sample_count(record, c) <= reservoir,
                    f"retained samples exceed the reservoir in {record['case']} {op}")
    # A nonzero duration measures whatever the workers completed in the window.
    # A fixed request count must instead match the producer's exact schedule.
    # The memory-tail block verifies its own stronger fixed-count trace.
    if check_schedule and record["settings"].get("SECONDS", 0) == 0:
        require("OPS" in record["settings"], f"missing fixed request count in {record['case']}")
        schedule = fixed_count_schedule(record)
        for op, (completed, data_bytes) in schedule.items():
            c = classes[op]
            require(c["completed"] == completed and c["bytes"] == data_bytes,
                    f"unexpected {op} completion or bytes in {record['case']}")
    # Every schedule records one logical size per completed call, so a
    # duration-based record cannot carry arbitrary totals into user_bytes_s
    # and sst_output_per_logical_byte. The fixed-count block above pins the
    # call count itself to the producer's plan; the memory-tail suite checks
    # its own stronger fixed-count trace.
    if check_schedule:
        for op, c in classes.items():
            require(c["bytes"] == c["completed"] * per_call_bytes(record, op),
                    f"unexpected {op} logical bytes in {record['case']}")


def case_labels(record):
    """The (sync, entropy) tokens embedded in a measured case name."""
    case = record["case"]
    if case.startswith("same-db-"):
        return case[len("same-db-"):], None
    if case.startswith("sync-") and "-entropy-" in case:
        sync, entropy = case[len("sync-"):].split("-entropy-", 1)
        return sync, entropy
    for prefix in ("writer-paced-", "reader-paced-", "writer-", "reader-"):
        if case.startswith(prefix):
            return case[len(prefix):], None
    return None, None


def validate_emitted_config(record, meta):
    settings = record["settings"]
    sync, entropy = case_labels(record)
    config = record.get("config")
    if sync is not None:
        require(sync in ("false", "true") and settings.get("SYNC") == sync,
                f"case sync label disagrees with settings in {record['case']}")
        if config is not None:
            require(config.get("sync") == sync,
                    f"case sync label disagrees with emitted config in {record['case']}")
    if entropy is not None:
        require(entropy in ("false", "true") and str(settings.get("ENTROPY", "true")) == entropy,
                f"case entropy label disagrees with settings in {record['case']}")
        if config is not None:
            require(str(config.get("entropy")) == entropy,
                    f"case entropy label disagrees with emitted config in {record['case']}")
    # A base seed of zero still fixes the per-round seed; only an absent seed
    # leaves the historical fixed records unchecked.
    if meta.get("seed") is not None and record.get("round"):
        require(settings.get("SEED") == meta["seed"] + record["round"],
                f"unexpected round seed in {record['case']} round {record['round']}")
    if config is not None:
        expected_pool = settings.get("POOL_MIB", 64)
        require(config.get("mode") == record["mode"]
                and config.get("ops") == settings["OPS"]
                and config.get("seed") == settings["SEED"]
                and config.get("rate") == settings.get("RATE", 0)
                and config.get("seconds") == settings.get("SECONDS", 0)
                and config.get("buffer_mib") == settings.get("BUFFER_MIB", 16)
                and config.get("depth") == settings.get("IMMUTABLES", 4)
                and config.get("pool_mib") == expected_pool
                and str(config.get("entropy")) == str(settings.get("ENTROPY", "true"))
                and str(config.get("sync")) == str(settings.get("SYNC", "false")),
                f"emitted child config disagrees with settings in {record['case']}")
    run = record.get("run")
    if run is not None:
        placement = settings.get("PLACEMENT", "hot")
        if "placement" in run:
            require(run["placement"] == placement,
                    f"emitted placement disagrees with settings in {record['case']}")
        if "dbs" in run:
            count = 16 if record["mode"] == "memory" else (2 if placement == "split" else 1)
            require(type(run["dbs"]) is int and run["dbs"] == count,
                    f"emitted database count disagrees with settings in {record['case']}")
        if "instrumented" in run:
            expected_inst = "true" if record["arm"] == "stage-timing" else "false"
            require(str(run["instrumented"]) == expected_inst,
                    f"unexpected instrumentation state in {record['case']} {record['arm']}")


def check_pair(control, other):
    case = control["case"]
    if "binary" in control or "binary" in other:
        expected_other_bin = "candidate" if other["arm"] == "B" else "control"
        require(control.get("binary") == "control" and other.get("binary") == expected_other_bin,
                f"mislabeled binary in {case} round {control['round']}")
    varying = set()
    if other["arm"] == "split":
        varying.add("PLACEMENT")
        require(control["settings"].get("PLACEMENT") == "hot"
                and other["settings"].get("PLACEMENT") == "split",
                f"mislabeled placement in {case} round {control['round']}")
    if case.startswith(("buffer-", "envelope-")):
        varying.update(("IMMUTABLES", "BUFFER_MIB"))
        expected_control = MEMORY_ARMS[case.split("-", 1)[0]][0]
        for r in (control, other):
            actual = r["settings"]["IMMUTABLES"], r["settings"]["BUFFER_MIB"]
            if r["arm"] in ("A1", "A2", "AB1"):
                require(actual == expected_control, f"unexpected control geometry {actual} in {case}")
            else:
                require(r["arm"] == f"q{actual[0]}-b{actual[1]}", f"mislabelled geometry in {case}")
    for key in (control["settings"].keys() | other["settings"].keys()) - varying:
        require(control["settings"].get(key) == other["settings"].get(key),
                f"mismatched {key} in {case} round {control['round']}")
    require(control["classes"].keys() == other["classes"].keys(), "mismatched measured classes")
    if control["case"].startswith("envelope-"):
        for r in (control, other):
            s = r["settings"]
            require((s["IMMUTABLES"] + 1) * s["BUFFER_MIB"] == 30, "unequal buffer envelope")


def guard(suite, case, label, values, gains, noise, qualified_load):
    if suite in ("memory", "memory-tail") and label == "peak_kib":
        if suite == "memory-tail" and not qualified_load:
            return "offered-load-unqualified"
        return "within-1-GiB" if max(values) <= 1 << 20 else "over-1-GiB"
    primary = suite == "handoff" and case == "same-db-false" and label == "SmallPut_p99_us"
    control = ((suite in ("memory", "memory-tail") and
                ((case.endswith("-paced") and label == "SmallPut_p99_us") or
                 (case.endswith("-saturation") and label == "user_bytes_s"))) or
               (suite == "handoff" and
                ((case.startswith("writer-") and label in ("SmallPut_p99_us", "user_bytes_s")) or
                 (case.startswith("reader-") and label in ("Read_p99_us", "Read_ops_s")) or
                 (case.startswith("same-db-") and label in ("user_bytes_s", "sst_output_per_logical_byte")))))
    if not (primary or control):
        return ""
    if not qualified_load:
        return "offered-load-unqualified"
    if len(gains) < 5:
        return "fewer-than-five-pairs"
    gain = median(gains)
    if primary:
        return ("primary-met" if gain >= 15 and gain > noise and sum(g > 0 for g in gains) >= 4
                else "primary-unmet")
    if noise > 5:
        return "guard-inconclusive-AA"
    return "guard-met" if gain >= -5 else "guard-regression"


def summarize_reopen(records, rounds, writer, meta):
    geometries = {g for members in MEMORY_ARMS.values() for g in members}
    expected = {(size, "writable", q, b) for size in (10_000, 100_000) for q, b in geometries}
    expected |= {(size, "read-only", 4, 6) for size in (10_000, 100_000)}
    cells = defaultdict(dict)
    wal_bytes = {}
    for r in records:
        if "mode" in r:
            require(r["mode"] == "reopen", f"invalid reopen mode in {r['case']}")
        validate_emitted_config(r, meta)
        settings = r["settings"]
        size = settings["OPS"]
        q, b = settings.get("IMMUTABLES", 4), settings["BUFFER_MIB"]
        readonly = str(settings.get("READ_ONLY", "false")).lower() == "true"
        role = "read-only" if readonly else "writable"
        expected_label = ("read-only", str(size)) if readonly else ("durable-residual-wal", f"q{q}-b{b}")
        require((r["case"], r["arm"]) == expected_label, "mismatched reopen arm")
        key = size, role, q, b
        iteration = r["round"]
        result = r["reopen"]
        require(iteration not in cells[key], f"duplicate reopen round {key} {iteration}")
        require(settings["PREPARE_MIB"] == 64 and result["rows"] == size and result["wal_bytes"] > 0,
                f"invalid recovery fixture {key}")
        # The driver reads VmHWM and VmRSS separately. A background allocation
        # between those reads can make the later RSS exceed the earlier peak.
        require(result["open_peak_kib"] > 0 and result["open_rss_kib"] > 0,
                f"missing open-time memory {key}")
        cells[key][iteration] = result
        fixture = (size, iteration)
        require(wal_bytes.setdefault(fixture, result["wal_bytes"]) == result["wal_bytes"],
                f"unequal residual WAL lengths for {fixture}")
    require(cells.keys() == expected, f"missing or unexpected reopen geometries: {set(cells) ^ expected}")
    writer.writerow(["rows", "mode", "immutable_limit", "buffer_mib", "prepare_mib", "repetitions",
                     "open_us_median", "open_us_min", "open_us_max", "wal_bytes_median",
                     "open_rss_kib_median", "open_peak_kib_max", "after_verify_peak_kib_max"])
    for key, trials in sorted(cells.items()):
        require(set(trials) == set(rounds), f"incomplete reopen {key}: {set(trials)}")
        results = trials.values()
        times = [r["open_us"] for r in results]
        writer.writerow([*key, 64, len(results), median(times), min(times), max(times),
                         median(r["wal_bytes"] for r in results), median(r["open_rss_kib"] for r in results),
                         max(r["open_peak_kib"] for r in results),
                         max(r["after_verify_peak_kib"] for r in results)])


def summarize(meta, records, writer):
    suite = meta["suite"]
    rounds = range(1, meta["rounds"] + 1)
    if suite == "reopen":
        summarize_reopen(records, rounds, writer, meta)
        return
    groups = defaultdict(lambda: defaultdict(dict))
    for record in records:
        validate_record(record, check_schedule=suite != "memory-tail", meta=meta)
        if suite == "memory-tail":
            placement = record["settings"]["PLACEMENT"]
            expected_rate = {"hot": 251, "all": 1381}.get(placement)
            settings = {"RATE": expected_rate, "OPS": 20_000, "SEED": meta["seed"] + record["round"],
                        "SECONDS": 0, "BATCH_ENTRIES": 32, "POOL_MIB": 256}
            config = record["config"]
            emitted = {"mode": "memory", "rate": expected_rate, "ops": 20_000, "seconds": 0,
                       "seed": settings["SEED"], "pool_mib": 256, "entropy": "true", "sync": "false",
                       "sample": "false", "depth": record["settings"]["IMMUTABLES"],
                       "buffer_mib": record["settings"]["BUFFER_MIB"]}
            require(meta["rounds"] == 5 and record["round"] in rounds and record["binary"] == "control"
                    and record["mode"] == "memory" and expected_rate is not None
                    and record["case"] == f"envelope-{placement}-paced"
                    and all(config.get(k) == v for k, v in emitted.items())
                    and record["run"].get("placement") == placement
                    and record["run"]["instrumented"] == "false" and record["run"]["dbs"] == 16
                    and all(record["settings"].get(k) == v for k, v in settings.items()),
                    "unexpected memory-tail settings, seed or round")
            for name, count, bytes_per_call in (("SmallPut", 20_000, 16 + 128), ("Read", 20_000, 0),
                                                ("Batch", 320_000, 32 * (16 + 256))):
                values = record["classes"][name]
                require(values["completed"] == count and sample_count(record, values) == count
                        and values["bytes"] == count * bytes_per_call,
                        f"incomplete memory-tail {name} trace")
        elif record["round"]:
            validate_emitted_config(record, meta)
        if record["round"]:
            group = groups[record["case"]][record["round"]]
            require(record["arm"] not in group, f"duplicate {record['case']} round {record['round']}")
            group[record["arm"]] = record
    if suite == "mixed":
        controls = [r["arm"] for r in records if r["case"] == "single-stream" and r["round"] == 0]
        require(sorted(controls) == ["reader", "writer"], "missing or duplicate single-stream controls")
    if suite == "memory":
        required_gauges = {(f"gauge-{sweep}-{placement}", f"q{q}-b{b}")
                           for sweep, configs in MEMORY_ARMS.items()
                           for placement in ("hot", "all") for q, b in configs}
        gauges = [r for r in records if r["case"].startswith("gauge-")]
        require(len(gauges) == len(required_gauges)
                and {(r["case"], r["arm"]) for r in gauges} == required_gauges
                and all(r.get("sampled_peaks") for r in gauges), "incomplete memory gauge sweep")
    expected = expected_pairs(suite)
    require(groups.keys() == expected.keys(), f"missing or unexpected cases: {set(groups) ^ set(expected)}")
    writer.writerow(["case", "arm", "metric", "pairs", "control_median", "arm_median", "paired_gain_pct",
                     "aa_max_abs_pct", "improved_pairs", "gain_min_pct", "gain_max_pct", "arm_min",
                     "arm_max", "eligible_pairs", "load_kept_pairs", "status", "reference_max",
                     "reference_rss_status", "arm_rss_status", "matched_rss_budget"])
    for case, arms in sorted(expected.items()):
        trials = groups[case]
        require(set(trials) == set(rounds), f"incomplete rounds in {case}")
        for i, trial in trials.items():
            wanted = {"A1", "A2"} | arms
            if suite == "memory-tail":
                wanted.add("AB1")
            if suite == "mixed" and i == 1 and "metrics" in meta["binary_sha256"]:
                wanted.add("stage-timing")
            require(set(trial) == wanted, f"{case} round {i}, missing or unexpected arms: {set(trial) ^ wanted}")
        for arm in sorted(arms):
            observed = []
            load_ok = []
            for i in rounds:
                trial = trials[i]
                aa1, b, a2 = (trial[key] for key in ("A1", arm, "A2"))
                a = trial.get("AB1", aa1)
                if suite == "memory-tail":
                    check_pair(aa1, a)
                check_pair(a, b)
                check_pair(aa1, a2)
                observed.append(tuple(metrics(r) for r in (a, b, a2, aa1)))
                load_ok.append(all([load_kept(r) for r in (a, b, a2, aa1)]))
            metric_keys = list(observed[0][0])
            for round_obs in observed:
                for run_obs in round_obs:
                    require(set(run_obs) == set(metric_keys), f"mismatched metric keys in {case} {arm}")
            for key in metric_keys:
                paired = [tuple(r[key] for r in runs) for runs in observed]
                eligible = sum(all(x is not None for x in row) for row in paired)
                columns = [""] * 9
                reference_max = reference_budget = candidate_budget = matched_budget = ""
                if eligible < len(rounds):
                    status = "insufficient-p99-samples" if key.endswith("_p99_us") else "undefined-denominator"
                else:
                    baseline, values, duplicates, noise_baseline = zip(*paired)
                    reference_max = round(max(max(baseline), max(duplicates), max(noise_baseline)), 3)
                    if suite in ("memory", "memory-tail") and key == "peak_kib":
                        budget_kib = 1 << 20
                        reference_budget = "within" if reference_max <= budget_kib else "over"
                        candidate_budget = "within" if max(values) <= budget_kib else "over"
                        matched_budget = "both-within" if reference_budget == candidate_budget == "within" else "limited"
                    columns[:2] = [round(median(baseline), 3), round(median(values), 3)]
                    columns[7:9] = [round(min(values), 3), round(max(values), 3)]
                    if 0 in baseline or 0 in noise_baseline:
                        status = "zero-reference"
                    else:
                        sign = 1 if key.endswith(("_bytes_s", "_ops_s")) else -1
                        gains = [sign * 100 * (b-a)/a for a, b in zip(baseline, values)]
                        noise = max(100 * abs(a2-a)/a for a, a2 in zip(noise_baseline, duplicates))
                        columns[2:7] = [round(median(gains), 3), round(noise, 3), sum(g > 0 for g in gains),
                                        round(min(gains), 3), round(max(gains), 3)]
                        status = guard(suite, case, key, values, gains, noise, all(load_ok))
                writer.writerow([case, arm, key, len(rounds), *columns, eligible, sum(load_ok), status, reference_max,
                                 reference_budget, candidate_budget, matched_budget])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trials")
    args = parser.parse_args()
    with gzip.open(args.trials, "rt") as source:
        metadata = json.loads(next(source))["metadata"]
        summarize(metadata, [json.loads(line) for line in source], csv.writer(sys.stdout, lineterminator="\n"))
