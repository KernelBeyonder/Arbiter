"""Collect a gprofng CPU or allocation profile of one benchmark worker."""
import argparse
import json
import subprocess

from bench import SUITES, capture

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("mode", choices=["cpu", "heap"])
parser.add_argument("suite", choices=SUITES)
parser.add_argument("case")
parser.add_argument("jobs", type=int)
parser.add_argument("method")
parser.add_argument("output", help="new experiment directory ending in .er")
parser.add_argument("--iterations", type=int, default=1)
args = parser.parse_args()

build = capture("cargo", "build", "--locked", "--release", "--features",
                "bench-internals", "--bench", args.suite, "--message-format=json")
binary, = (item["executable"] for item in map(json.loads, build.splitlines())
           if item.get("executable") and item["target"]["name"] == args.suite)
flags = ["-p", "on"] if args.mode == "cpu" else ["-p", "off", "-H", "on"]
subprocess.run(["gprofng", "collect", "app", "-F", "off", *flags, "-o",
                args.output, binary, "--case", args.case, "--jobs", str(args.jobs),
                "--profile", args.method, "--repeat", str(args.iterations)], check=True, stdout=subprocess.DEVNULL)
subprocess.run(["gprofng", "display", "text", "-functions", args.output], check=True)
