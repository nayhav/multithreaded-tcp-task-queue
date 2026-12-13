"""Print per-trial and grouped Markdown tables for a fixed-duration benchmark."""

import argparse
from collections import Counter, defaultdict
from contextlib import redirect_stdout
import json
from pathlib import Path
import statistics


METRICS = ("median_ms", "p95_ms", "p99_ms")
LOAD_LABELS = {
    "full_client_count": "full",
    "partial_client_count": "partial",
    "no_sustained_completions": "stalled",
}


def table(headers, rows):
    print("| " + " | ".join(headers) + " |")
    print("| " + " | ".join("---" for _ in headers) + " |")
    for row in rows:
        print("| " + " | ".join(map(str, row)) + " |")


def statuses(phases):
    counts = Counter()
    for phase in phases:
        counts.update(phase["response_counts"])
    return ", ".join(f"{key} {value:,}" for key, value in counts.items() if value) or "none"


def admission(cases):
    phases = [case["initial_admission"] for case in cases if case["initial_admission"] is not None]
    if not phases:
        return "—"
    ready = sum(phase["response_counts"]["READY"] for phase in phases)
    busy = sum(phase["response_counts"]["BUSY"] for phase in phases)
    errors = sum(phase["error_count"] for phase in phases)
    timeouts = sum(phase["timeout_count"] for phase in phases)
    return f"{ready} / {busy} / {errors} / {timeouts}"


def spread(values, decimals):
    values = [value for value in values if value is not None]
    if not values:
        return "—"
    low, high = (f"{value:,.{decimals}f}" for value in (min(values), max(values)))
    return low if low == high else f"{low}–{high}"


def sustained(case):
    return case["load_status"] != "no_sustained_completions"


def at_cutoff(case):
    return case["measurement"]["client_stop_reasons"].get("window_elapsed", 0)


def format_number(value, decimals):
    return "—" if value is None else f"{value:,.{decimals}f}"


def trial_row(case):
    phase = case["measurement"]
    latency = phase["latency"]["successful_operations"]
    rate = phase["completed_operations_per_second"] if sustained(case) else None
    return (
        case["mode"], case["clients"], case["repetition"], format_number(phase["duration_seconds"], 3),
        f"{at_cutoff(case)} ({LOAD_LABELS[case['load_status']]})", format_number(rate, 1),
        " / ".join(format_number(latency[key], 3) for key in METRICS),
        admission([case]), statuses([phase]), phase["error_count"], phase["timeout_count"],
    )


def group_row(mode, clients, cases):
    included = [case["measurement"] for case in cases if sustained(case)]
    phases = [case["measurement"] for case in cases]
    rates = [phase["completed_operations_per_second"] for phase in included]
    latency = [phase["latency"]["successful_operations"] for phase in included]
    load_counts = Counter(LOAD_LABELS[case["load_status"]] for case in cases)
    return (
        mode, clients, spread((at_cutoff(case) for case in cases), 0),
        " / ".join(str(load_counts[label]) for label in LOAD_LABELS.values()),
        format_number(statistics.median(rates), 1) if rates else "—", spread(rates, 1),
        " / ".join(spread((trial[key] for trial in latency), 3) for key in METRICS),
        admission(cases), statuses(phases), sum(phase["error_count"] for phase in phases),
        sum(phase["timeout_count"] for phase in phases),
    )


def render(data):
    if not data["complete"]:
        print("**Incomplete matrix.** Tables include only recorded trials.\n")
    groups = defaultdict(list)
    for case in sorted(data["cases"], key=lambda row: (row["mode"] != "persistent", row["mode"],
                                                       row["clients"], row["repetition"])):
        groups[case["mode"], case["clients"]].append(case)

    print("## Per-trial results\n")
    print("Rates for partial trials describe only the clients that sustained load. "
          "Latency columns show successful replies. Unlisted response statuses had zero replies.\n")
    table(
        ("Mode", "Clients", "Trial", "Measured s", "At cutoff", "Completed/s", "p50 / p95 / p99 ms",
         "Initial ready / busy / errors / timeouts", "Measured replies", "Errors", "Timeouts"),
        (trial_row(case) for cases in groups.values() for case in cases),
    )
    print("\n## Summary by configuration\n")
    table(
        ("Mode", "Clients", "At cutoff", "Full / partial / stalled trials", "Median completed/s", "Completed/s range",
         "p50 / p95 / p99 ranges (ms)", "Initial ready / busy / errors / timeouts", "Measured replies",
         "Errors", "Timeouts"),
        (group_row(mode, clients, cases) for (mode, clients), cases in groups.items()),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.output is not None and args.output.resolve() == args.result.resolve():
        parser.error("--output must differ from the input report")
    data = json.loads(args.result.read_text(encoding="utf-8"))
    if data.get("schema_version") != 2 or data["configuration"]["duration_seconds"] is None:
        parser.error("expected a fixed-duration benchmark report with schema version 2")
    if args.output is None:
        render(data)
    else:
        with args.output.open("w", encoding="utf-8") as stream, redirect_stdout(stream):
            render(data)


if __name__ == "__main__":
    main()
