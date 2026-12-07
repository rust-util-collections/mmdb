"""Shared offered-load check for engine_profile calibration and paired decisions."""
import math


def validate_class_counters(operation, row):
    """Reject a class row whose latency or queue backlog cannot be interpreted."""
    p99 = row.get("arrival_p99_us")
    if not isinstance(p99, (int, float)) or isinstance(p99, bool) or not math.isfinite(p99) or p99 <= 0:
        raise ValueError(f"invalid arrival p99 for {operation}: {p99!r}")
    for field in ("outstanding_half", "outstanding_end"):
        value = row.get(field)
        if (not isinstance(value, (int, float)) or isinstance(value, bool)
                or not math.isfinite(value) or value < 0):
            raise ValueError(f"invalid {field} for {operation}: {value!r}")


def backlog_allowance(mode, operation, row):
    validate_class_counters(operation, row)
    # A cut is taken at the scheduled arrival of the last included request.
    # Each contributing stream can still have that one call outstanding.
    # Older records predate the explicit stream count. The memory workload
    # has 16 Batch issuers at both placements; each remaining class has one.
    expected = 16 if mode == "memory" and operation == "Batch" else 1
    streams = row.get("streams", expected)
    if type(streams) is not int or streams != expected or streams > row["offered"]:
        raise ValueError(f"invalid stream count for {operation}: {streams}")
    return max(2, streams, row["offered"] // 100)


def load_kept(record):
    # Validate every class even for an unpaced record: RATE zero only disables
    # the backlog criterion, not the measurement checks. Checking all classes
    # also keeps a failure in the first one from hiding an invalid later class.
    paced = bool(record["settings"].get("RATE", 0))
    kept = True
    for operation, row in record["classes"].items():
        allowance = backlog_allowance(record["mode"], operation, row)
        if paced and (row["outstanding_end"] > allowance
                      or row["outstanding_end"] - row["outstanding_half"] > allowance):
            kept = False
    return kept
