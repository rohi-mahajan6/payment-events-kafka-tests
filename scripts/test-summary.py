#!/usr/bin/env python3
"""Summarize JUnit XML reports for a CI job.

Writes a Markdown table (tests, failures, errors, skipped per suite) to $GITHUB_STEP_SUMMARY
and stdout. Exits 1 if a report is missing or a suite ran 0 tests: a green job that tested
nothing is a failure.

    test-summary.py --title "Unit tests" --suite "pytest=reports/pytest.xml"
"""
import argparse
import glob
import os
import sys
import xml.etree.ElementTree as ET


def totals(pattern):
    files = sorted(glob.glob(pattern))
    t = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    for path in files:
        root = ET.parse(path).getroot()
        for suite in ([root] if root.tag == "testsuite" else root.iter("testsuite")):
            for key in t:
                t[key] += int(suite.get(key, 0))
    return files, t


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--title", required=True)
    parser.add_argument("--suite", action="append", required=True, help="LABEL=GLOB")
    args = parser.parse_args()
    lines = [f"### {args.title}", "", "| Suite | Tests | Failures | Errors | Skipped |", "|---|---:|---:|---:|---:|"]
    problems = []
    for spec in args.suite:
        label, _, pattern = spec.partition("=")
        files, t = totals(pattern)
        if not files:
            problems.append(f"{label}: no report matches {pattern}")
        elif t["tests"] == 0:
            problems.append(f"{label}: 0 tests ran")
        lines.append(f"| {label} | {t['tests']} | {t['failures']} | {t['errors']} | {t['skipped']} |")
    lines += [""] + [f"**FAIL:** {p}" for p in problems]
    text = "\n".join(lines) + "\n"
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(text)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
