#!/usr/bin/env python3
"""Formats `gungraun --output-format=json` (NDJSON) into a compact critcmp-style table."""

import argparse
import json
import math
import sys


def fmt_int(value):
    if value is None:
        return "N/A"
    return f"{int(round(value)):,}"


def fmt_diff(old_val, new_val):
    if old_val is None or new_val is None:
        return "N/A"
    if old_val == 0:
        return "0.00%" if new_val == 0 else "+inf%"
    pct = (new_val - old_val) / old_val * 100.0
    sign = "+" if pct > 0 else ""
    return f"{sign}{pct:.2f}%"


def fmt_geomean_pct(ratios):
    valid = [r for r in ratios if r is not None and r > 0]
    if not valid:
        return "N/A"
    geomean = math.exp(sum(math.log(r) for r in valid) / len(valid))
    pct = (geomean - 1.0) * 100.0
    sign = "+" if pct > 0 else ""
    return f"{sign}{pct:.2f}%"


def extract_metric(metrics, key):
    entry = metrics.get(key)
    if not isinstance(entry, dict):
        return None, None
    values = entry.get("values") or {}
    return values.get("old"), values.get("new")


def render_table(headers, rows, right_align):
    widths = [len(h) for h in headers]
    for row in rows:
        if row is None:
            continue
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))

    def fmt_row(cells):
        parts = []
        for i, cell in enumerate(cells):
            if i in right_align:
                parts.append(cell.rjust(widths[i]))
            else:
                parts.append(cell.ljust(widths[i]))
        return "  ".join(parts).rstrip()

    lines = [
        fmt_row(headers),
        "  ".join("-" * w for w in widths),
    ]
    for row in rows:
        if row is None:
            lines.append("  ".join("-" * w for w in widths))
        else:
            lines.append(fmt_row(row))
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--candidate-only",
        action="store_true",
        help="Show only candidate metrics (when no main baseline exists yet).",
    )
    args = parser.parse_args()

    records = []
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            continue

    if not records:
        print("No gungraun benchmark results found.")
        return

    rows = []
    group_ratios = {}

    for rec in records:
        group = rec.get("group", "")
        func = rec.get("function_name", "")
        bench_id = rec.get("id")
        name = f"{func}::{bench_id}" if bench_id else func

        profiles = rec.get("profiles") or []
        metrics = {}
        if profiles:
            data = profiles[0].get("data") or {}
            total = data.get("total") or {}
            metrics = total.get("metrics") or {}

        old_ir, new_ir = extract_metric(metrics, "Ir")
        old_cy, new_cy = extract_metric(metrics, "EstimatedCycles")

        if args.candidate_only:
            rows.append([group, name, fmt_int(new_ir), fmt_int(new_cy)])
        else:
            rows.append(
                [
                    group,
                    name,
                    fmt_int(old_ir),
                    fmt_int(new_ir),
                    fmt_diff(old_ir, new_ir),
                    fmt_int(old_cy),
                    fmt_int(new_cy),
                    fmt_diff(old_cy, new_cy),
                ]
            )
            ir_ratio = (new_ir / old_ir) if (old_ir and new_ir) else None
            cy_ratio = (new_cy / old_cy) if (old_cy and new_cy) else None
            group_ratios.setdefault((group, func), ([], []))[0].append(ir_ratio)
            group_ratios[(group, func)][1].append(cy_ratio)

    if args.candidate_only:
        headers = ["group", "benchmark", "candidate (Ir)", "candidate (cycles)"]
        right_align = {2, 3}
    else:
        headers = [
            "group",
            "benchmark",
            "main (Ir)",
            "candidate (Ir)",
            "diff (Ir)",
            "main (cycles)",
            "candidate (cycles)",
            "diff (cycles)",
        ]
        right_align = {2, 3, 4, 5, 6, 7}
        if group_ratios:
            rows.append(None)
            for (group, func), (ir_ratios, cy_ratios) in group_ratios.items():
                rows.append(
                    [
                        group,
                        f"{func} (geomean)",
                        "",
                        "",
                        fmt_geomean_pct(ir_ratios),
                        "",
                        "",
                        fmt_geomean_pct(cy_ratios),
                    ]
                )

    print(render_table(headers, rows, right_align))


if __name__ == "__main__":
    main()
