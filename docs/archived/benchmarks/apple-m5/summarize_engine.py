"""Summarize five independent native A/A and A/B pairs from raw benchmark output."""
import argparse
from collections import defaultdict
import csv
import gzip
import json
from math import isfinite
from pathlib import Path
from statistics import median
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "engine-profile"))
from paced_load import load_kept

# Arrival latencies produced by the Apple engine and L0 producers. A measured
# arm must report a finite, strictly positive p99 before it contributes a gain.
LATENCY_KEYS = ("smallput_p99_us", "read_p99_us", "write_p99_us")


def validate_latency(metric, value, where):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or value <= 0:
        raise ValueError(f"nonpositive or nonfinite {metric} in {where}")


def counters(line):
    values = {}
    for token in line.split():
        key, sep, value = token.partition("=")
        if sep:
            try:
                values[key] = int(value)
            except ValueError:
                try:
                    values[key] = float(value)
                except ValueError:
                    values[key] = value
    return values


def observation(row):
    settings = row["settings"]
    if row["mode"] in ("gap", "native", "sentinel"):
        data = counters(row["raw"])
        if not (data.get("mode", "").lower() == row["mode"]
                and data.get("seed") == settings["SEED"]
                and data.get("rate") == settings["RATE"]
                and data.get("subs") == settings["SUBS"]
                and (data.get("trace_cold") == "true") == (settings.get("COLD_ROWS", 0) > 0)
                and data["write_ops"] == data["read_ops"] == settings["OPS"]
                and data["l1_start"] == 24 and data["multi_target_jobs"] > 0
                and 1 <= data["peak_ranges"] <= settings["SUBS"]
                and (data["parallel_jobs"] > 0) == (data["peak_ranges"] > 1) == (settings["SUBS"] > 1)):
            raise ValueError("L0 input, completion or concurrency check failed")
        result = {
            "stall_ms_per_GiB": data["l0_stall_ns"] / 1e6 / (data["user_bytes"] / 2**30),
            "read_p99_us": data["read_arrival_p99_ns"] / 1000,
            "write_p99_us": data["write_arrival_p99_ns"] / 1000,
        }
        for key in ("initial_cold_consumed_bytes", "output_file_bytes", "peak_ranges",
                    "l0_end", "rewrite_jobs", "logical_cold_emitted_bytes"):
            if isinstance(data[key], int):
                result[key] = data[key]
        return result, None

    # The engine_profile producer rejects a rate and a duration in the same
    # run (`benches/engine_profile/main.rs`), and builds every batch stream
    # with positive entries and ratio (`benches/engine_profile/concurrent.rs`).
    # These are the same record invariants the Linux summarizer enforces.
    rate = settings.get("RATE", 0)
    seconds = settings.get("SECONDS", 0)
    for name, value in (("RATE", rate), ("SECONDS", seconds)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"invalid {name} in {row['case']}")
    if rate and seconds:
        raise ValueError(f"RATE and SECONDS are mutually exclusive in {row['case']}")
    if row["mode"] == "mixed":
        # Every mixed case is paced with a positive calibrated rate over a
        # fixed count, matching the Linux summarizer. Dropping the rate to zero
        # and claiming a duration would otherwise skip the fixed-count check.
        if rate <= 0:
            raise ValueError(f"missing mixed pacing rate in {row['case']}")
        if seconds != 0:
            raise ValueError(f"mixed cases run a fixed count, not a duration, in {row['case']}")
    lines = row["raw"].splitlines()
    cfg = counters(next(line for line in lines if line.startswith("config ")))
    run = counters(next(line for line in lines if line.startswith("run ")))
    if not (cfg.get("mode") == row["mode"]
            and cfg.get("ops") == settings["OPS"]
            and cfg.get("rate") == settings.get("RATE", 0)
            and cfg.get("seconds") == settings.get("SECONDS", 0)
            and cfg.get("buffer_mib") == settings.get("BUFFER_MIB", 16)
            and cfg.get("depth") == settings.get("IMMUTABLES", 4)
            and cfg.get("pool_mib") == settings.get("POOL_MIB", 64)
            and cfg.get("seed") == settings["SEED"]
            and str(cfg.get("entropy")) == str(settings.get("ENTROPY", "true"))
            and str(cfg.get("sync")) == str(settings.get("SYNC", "false"))
            and run.get("placement") == settings.get("PLACEMENT")
            and str(run.get("instrumented")) == "false"):
        raise ValueError(f"child config disagrees with settings in {row['case']}")
    classes = {}
    for line in lines:
        if line.startswith("class "):
            data = counters(line)
            if not (data["offered"] == data["completed"] > 0 and data["rejected"] == 0):
                raise ValueError("incomplete request stream")
            if not 0 < data["sampled"] <= data["completed"]:
                raise ValueError("invalid retained sample count")
            if seconds and data["sampled"] > settings["OPS"] * (16 if row["mode"] == "memory" and data["op"] == "Batch" else 1):
                raise ValueError("retained samples exceed the reservoir")
            classes[data["op"]] = data
    required = {"SmallPut", "Read", "Batch"}
    if row["mode"] == "mixed":
        required.update(("FreshSnapshot", "HeldSnapshot"))
    if set(classes) != required or min(run["seconds"], run["peak_kib"], run["rss_after_preload_kib"]) <= 0:
        raise ValueError("missing stream, positive RSS or timed duration")
    memory = row["mode"] == "memory"
    entries = settings.get("BATCH_ENTRIES", 64 if memory else 4096)
    if isinstance(entries, bool) or not isinstance(entries, int) or entries <= 0:
        raise ValueError(f"invalid BATCH_ENTRIES in {row['case']}")
    ratio = settings.get("BATCH_RATIO", 128)
    if not memory and (isinstance(ratio, bool) or not isinstance(ratio, int) or ratio <= 0):
        raise ValueError(f"invalid BATCH_RATIO in {row['case']}")
    batch = classes["Batch"]
    put = classes["SmallPut"]
    if (batch["bytes"] != batch["completed"] * entries * (16 + 256)
            or put["bytes"] != put["completed"] * (16 + 128)
            or any(data["bytes"] for op, data in classes.items() if op not in ("Batch", "SmallPut"))):
        raise ValueError("logical bytes differ from the completed writes")
    issuers = 16 if memory else 1
    expected_dbs = 16 if memory else (2 if run.get("placement") == "split" else 1)
    if (batch["streams"] != issuers or any(data["streams"] != 1 for op, data in classes.items() if op != "Batch")
            or run.get("dbs") != expected_dbs or (memory and entries != 32)):
        raise ValueError("unexpected stream, DB or batch-entry count")
    if not seconds:
        ops = settings["OPS"]
        expected_batches = issuers * ops if memory else (ops + ratio - 1) // ratio
        if (batch["completed"] != expected_batches
                or any(data["completed"] != ops for op, data in classes.items() if op != "Batch")):
            raise ValueError("fixed-count trace did not complete every requested operation")
    result = {}
    for op in ("SmallPut", "Read"):
        data = classes[op]
        result[op.lower() + "_p99_us"] = data["arrival_p99_us"] if data["sampled"] >= 10_000 else None
    logical_bytes = sum(c["bytes"] for c in classes.values())
    result.update({
        "peak_rss_MiB": run["peak_kib"] / 1024,
        "logical_MiB_s": logical_bytes / (run["seconds"] * 2**20),
        "compaction_output_MiB": run["compaction_output_bytes"] / 2**20,
        "compaction_output_per_logical_byte": run["compaction_output_bytes"] / logical_bytes,
        "final_l0": run["after_l0"],
        "final_immutables": run["after_immutables"],
    })
    return result, load_kept({**row, "classes": classes})


def validate_pair_group(case, round_num, seed_base, group):
    if set(group) != {"A1", "A2", "AB1", "B"}:
        raise ValueError(f"incomplete arms in {case} round {round_num}")
    rows = {arm: entry[0] for arm, entry in group.items()}
    expected_seed = seed_base + round_num if seed_base is not None else rows["A1"]["settings"]["SEED"]
    if any(r["settings"]["SEED"] != expected_seed for r in rows.values()):
        raise ValueError(f"seed mismatch in {case} round {round_num}")
    control_sig = {(rows[arm]["mode"], rows[arm].get("binary"),
                    tuple(sorted(rows[arm]["settings"].items()))) for arm in ("A1", "A2", "AB1")}
    if len(control_sig) != 1:
        raise ValueError(f"inconsistent control arms in {case} round {round_num}")
    a, b = rows["AB1"], rows["B"]
    sa, sb = a["settings"], b["settings"]
    if case == "fence":
        ok = a["mode"] == "sentinel" and b["mode"] == "native" and a.get("binary") == b.get("binary") == "l0" and sa == sb
    elif case == "parallel":
        ok = (a["mode"] == b["mode"] == "gap" and a.get("binary") == "l0" and b.get("binary") == "two-range"
              and sa.get("SUBS") == 1 and sb.get("SUBS") == 2
              and {k: v for k, v in sa.items() if k != "SUBS"} == {k: v for k, v in sb.items() if k != "SUBS"})
    elif case.startswith("handoff-"):
        sync = case.split("-", 1)[1]
        # The producer only emits the true/false durability tokens, so a
        # label, settings and emitted config that agree on anything else
        # (e.g. "unknown", or "None" from an omitted SYNC) is mislabeled.
        ok = (sync in ("true", "false")
              and a["mode"] == b["mode"] == "mixed" and a.get("binary") == "control" and b.get("binary") == "handoff"
              and sa == sb and all(str(r["settings"].get("SYNC")) == sync
                                   and r["settings"].get("PLACEMENT") == "hot"
                                   for r in rows.values()))
    elif case.startswith("mixed-"):
        sync = case.split("-", 1)[1]
        ok = (sync in ("true", "false")
              and a["mode"] == b["mode"] == "mixed" and a.get("binary") == b.get("binary") == "control"
              and sa.get("PLACEMENT") == "hot" and sb.get("PLACEMENT") == "split"
              and {k: v for k, v in sa.items() if k != "PLACEMENT"} == {k: v for k, v in sb.items() if k != "PLACEMENT"}
              and all(str(r["settings"].get("SYNC")) == sync for r in rows.values()))
    elif a["mode"] == "memory":
        varying = {"IMMUTABLES", "BUFFER_MIB"}
        parts = case.split("-")
        label_ok = (len(parts) == 2 and parts[0] in ("hot", "all")
                    and parts[1] in ("paced", "saturation")
                    and all(r["settings"].get("PLACEMENT") == parts[0]
                            and ((r["settings"].get("RATE", 0) > 0
                                  and r["settings"].get("SECONDS", 0) == 0)
                                 if parts[1] == "paced"
                                 else (r["settings"].get("RATE", 0) == 0
                                       and r["settings"].get("SECONDS", 0) > 0))
                            for r in rows.values()))
        ok = (label_ok and b["mode"] == "memory" and a.get("binary") == b.get("binary") == "control"
              and (sa.get("IMMUTABLES"), sa.get("BUFFER_MIB")) == (4, 6)
              and (sb.get("IMMUTABLES"), sb.get("BUFFER_MIB")) == (2, 10)
              and {k: v for k, v in sa.items() if k not in varying} == {k: v for k, v in sb.items() if k not in varying})
    else:
        ok = False
    if not ok:
        raise ValueError(f"mislabeled or mismatched candidate/control arms in {case} round {round_num}")


def summarize(packet, output):
    cases = defaultdict(lambda: defaultdict(dict))
    with gzip.open(packet, "rt") as source:
        meta = json.loads(next(source))["metadata"]
        seed_base = meta.get("seed_base")
        for line in source:
            row = json.loads(line)
            arm = row["arm"]
            if arm not in {"A1", "A2", "AB1", "B"}:
                continue
            group = cases[row["case"]][row["round"]]
            if arm in group:
                raise ValueError(f"duplicate {arm} in {row['case']} round {row['round']}")
            group[arm] = (row, *observation(row))
    if not cases:
        raise ValueError("no paired trials in packet")
    output.writerow(("case", "metric", "n_pairs", "ab_reference", "candidate", "gain_pct",
                     "max_AA_pct", "pairs_favoring_candidate", "kept_pairs", "min_value", "max_value"))
    for case, rounds in sorted(cases.items()):
        if set(rounds) != {1, 2, 3, 4, 5}:
            raise ValueError(f"expected rounds 1..5 for {case}, got {sorted(rounds)}")
        for round_num, group in sorted(rounds.items()):
            validate_pair_group(case, round_num, seed_base, group)
        for metric in next(iter(rounds.values()))["B"][1]:
            values = [{arm: trial[1][metric] for arm, trial in group.items()} for group in rounds.values()]
            if any(None in v.values() for v in values):
                continue
            # A latency input must be a finite positive measurement on every
            # arm before its ratio can contribute a gain.
            if metric in LATENCY_KEYS:
                for v in values:
                    for arm, value in v.items():
                        validate_latency(metric, value, f"{case} arm {arm}")
            # Concurrency and ending debt describe the work performed in an arm.
            diagnostic = metric in ("peak_ranges", "l0_end", "rewrite_jobs", "final_l0", "final_immutables")
            direction = 1 if metric == "logical_MiB_s" else -1
            gains = [direction * 100 * (v["B"] / v["AB1"] - 1) for v in values if v["AB1"] and not diagnostic]
            noise = [100 * abs(v["A2"] / v["A1"] - 1) for v in values if v["A1"]]
            kept = [all(v[2] for v in group.values()) for group in rounds.values()
                    if group["B"][2] is not None]
            output.writerow([case, metric, len(values), round(median(v["AB1"] for v in values), 3),
                             round(median(v["B"] for v in values), 3),
                             round(median(gains), 2) if len(gains) == len(values) else "",
                             round(max(noise), 2) if len(noise) == len(values) else "",
                             sum(gain > 0 for gain in gains) if len(gains) == len(values) else "",
                             sum(kept) if kept else "",
                             round(min(min(v.values()) for v in values), 3),
                             round(max(max(v.values()) for v in values), 3)])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("packet", type=Path)
    summarize(parser.parse_args().packet, csv.writer(sys.stdout, lineterminator="\n"))
