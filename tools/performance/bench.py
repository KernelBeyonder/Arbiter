"""Run isolated benchmarks, summarize a directory or compare two runs."""
import argparse
import csv
import json
import platform
import statistics
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SUITES = ("runtime", "graph_planning", "dense_graph", "graph_construction")


def capture(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def run(folder, suites, repeat):
    folder.mkdir(parents=True, exist_ok=False)
    metadata = dict(commit=capture("git", "rev-parse", "HEAD"),
                    changes=capture("git", "status", "--short"),
                    rust=capture("rustc", "-Vv"), system=platform.platform(),
                    suites=suites, repeat=repeat)
    (folder / "environment.json").write_text(json.dumps(metadata, indent=2))
    for suite in suites:
        tmp = folder / (suite + ".tmp")
        with tmp.open("w") as output:
            subprocess.run(["cargo", "bench", "--locked", "--features", "bench-internals",
                            "--bench", suite, "--", "--repeat", str(repeat)],
                           cwd=ROOT, stdout=output, check=True)
        tmp.rename(tmp.with_suffix(".csv"))


def samples(folder):
    groups = defaultdict(list)
    metadata = json.loads((folder / "environment.json").read_text())
    for suite in metadata["suites"]:
        with (folder / (suite + ".csv")).open() as stream:
            for row in csv.DictReader(stream):
                key = suite, row["case"], int(row["jobs"]), row["method"]
                for field, value in row.items():
                    if value and field.endswith(("_ns", "_kib")):
                        groups[key + (field,)].append(int(value))
    if not groups or any(len(v) != metadata["repeat"] for v in groups.values()):
        raise ValueError(f"Incomplete samples in {folder}")
    return groups


def report(folder, other=None):
    groups = samples(folder)
    after = samples(other) if other else None
    if other and groups.keys() != after.keys():
        raise ValueError("Runs must contain the same cases and metrics")
    out = csv.writer(sys.stdout)
    fields = ["suite", "case", "jobs", "method", "metric", "samples", "median", "mad"]
    out.writerow(fields + (["after_median", "change_pct"] if other else []))
    for key, values in sorted(groups.items()):
        center = statistics.median(values)
        mad = statistics.median(abs(v - center) for v in values)
        row = [*key, len(values), center, mad]
        if other:
            new = statistics.median(after[key])
            row.extend([new, round(100 * (new / center - 1), 2) if center else ""])
        out.writerow(row)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="command")
    for action in ("run", "summary", "compare"):
        sub = commands.add_parser(action)
        sub.add_argument("folder", type=Path)
        if action == "run":
            sub.add_argument("--suite", choices=SUITES, action="append")
            sub.add_argument("--repeat", type=int, default=4)
        elif action == "compare":
            sub.add_argument("other", type=Path)
    args = parser.parse_args()
    if args.command == "run":
        if args.repeat < 1:
            parser.error("repeat must be positive")
        run(args.folder, args.suite or SUITES, args.repeat)
    report(args.folder, getattr(args, "other", None))
