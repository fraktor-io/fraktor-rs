#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reconcile a Linux workspace run with the downloadable LCOV file."""

import json
import re
import sys
from collections import Counter
from pathlib import Path

EXCLUDE = (
    r"/(tests|examples|benches|generated|test_support|fraktor-remote-port)/"
    r"|/(build|tests?|test_support|generated|.*[._-](tests?|generated))\.rs$"
)
OMITTED = {
    "fraktor-examples": "example sources",
    "fraktor-remote-port": "trait declarations and an enum with derived implementations",
}


def target_name(package, target):
    return f"{package}/{target['kind'][0]}/{target['name']}"


def binary_plan(packages, events):
    names = {p["id"]: p["name"] for p in packages}
    features = {name: set() for name in names.values()}
    binaries = {}
    finished = False
    for line in events:
        event = json.loads(line)
        if event["reason"] == "build-finished":
            finished = event["success"]
        if event["reason"] != "compiler-artifact" or event["package_id"] not in names:
            continue
        package = names[event["package_id"]]
        features[package].update(event["features"])
        if event["profile"]["test"] and event["executable"]:
            binaries[event["executable"]] = target_name(package, event["target"])

    errors = [] if finished else ["incomplete Cargo test build"]
    selected = set(binaries.values())
    print("### Excluded targets\n")
    for package in packages:
        name = package["name"]
        for target in package["targets"]:
            label = target_name(name, target)
            if label in selected or target["kind"] == ["custom-build"]:
                continue
            missing = sorted(set(target.get("required-features", [])) - features[name])
            if not target["test"]:
                print(f"- {label} excluded (test=false)")
            elif missing:
                print(f"- {label} excluded (requires {', '.join(missing)})")
            else:
                errors.append(f"{label} missing from Cargo test build")
    return binaries, errors


def test_counts(log, binaries):
    passed = Counter()
    errors = []
    pending = binaries.copy()
    active = None
    print("\n### Completed binaries with no passing tests\n")
    for line in log:
        if line.startswith("coverage-binary="):
            if active:
                errors.append(f"incomplete test run in {active}")
            path = line.rstrip().split("=", 1)[1]
            active = pending.pop(path, None)
            if not active:
                errors.append(f"duplicate or unexpected test binary {Path(path).name}")
        elif active and line.startswith("test result:"):
            match = re.match(r"test result: ok\. (\d+) passed; 0 failed;", line)
            if match:
                count = int(match[1])
                passed[active.split("/", 1)[0]] += count
                if count == 0:
                    print(f"- {active} completed with 0 tests passed")
            else:
                errors.append(f"failed tests in {active}")
            active = None
    if active:
        errors.append(f"incomplete test run in {active}")
    errors.extend(f"{label} not run" for label in sorted(pending.values()))
    if not sum(passed.values()):
        errors.append("no tests passed")
    return passed, errors


def line_counts(record, path):
    counts = {}
    totals = {}
    for line in record:
        key, _, value = line.partition(":")
        if key == "DA":
            match = re.fullmatch(r"(\d+),(\d+)(?:,[^,]+)?", value)
            if not match:
                raise ValueError(f"Invalid line count in {path}")
            number, hits = map(int, match.groups())
            if number == 0 or number in counts:
                raise ValueError(f"Invalid line number in {path}")
            counts[number] = hits > 0
        elif key in ("LF", "LH"):
            if key in totals or not value.isdecimal():
                raise ValueError(f"Invalid {key} in {path}")
            totals[key] = int(value)
    found, hit = len(counts), sum(counts.values())
    if totals != {"LF": found, "LH": hit}:
        raise ValueError(f"Invalid LCOV totals for {path}. DA records give LF={found}, LH={hit}.")
    return hit, found


def coverage(lines, packages):
    executed, executable = Counter(), Counter()
    missed = {}
    record = []
    for line in lines:
        if line.rstrip() != "end_of_record":
            record.append(line.rstrip())
            continue
        sources = [entry[3:] for entry in record if entry.startswith("SF:")]
        if len(sources) != 1:
            raise ValueError("Invalid source record")
        path = Path(sources[0]).resolve()
        owner = next((name for root, name in packages.items() if path.is_relative_to(root / "src")), None)
        if not owner or owner in OMITTED or path in missed or re.search(EXCLUDE, str(path)):
            raise ValueError(f"Invalid or duplicate source {path}")
        hit, found = line_counts(record, path)
        executed[owner] += hit
        executable[owner] += found
        missed[path] = found - hit
        record.clear()
    if record:
        raise ValueError("Invalid incomplete LCOV record")
    return executed, executable, missed


def row(name, hit, found, passed):
    print(f"| {name} | {hit} | {found} | {hit / found:.2%} | {passed} |")


def main():
    metadata = json.loads(Path("metadata.json").read_text())
    packages = {Path(p["manifest_path"]).resolve().parent: p["name"] for p in metadata["packages"]}
    with Path("binaries.jsonl").open() as events:
        binaries, errors = binary_plan(metadata["packages"], events)
    with Path("tests.log").open(errors="replace") as log:
        passed, run_errors = test_counts(log, binaries)
    errors.extend(run_errors)
    print("\n### Line coverage scope\n")
    for name in packages.values():
        if name not in passed:
            errors.append(f"{name} not run or no completed test binary")
        elif name in OMITTED:
            print(f"- {name} excluded from line counts ({OMITTED[name]}). Tests passed: {passed[name]}.")
    if "--failed" in sys.argv:
        errors.append("Coverage command failed. See the step log for the failing command.")
    if errors:
        for error in errors:
            print(f"- {error}")
        return 1

    with Path("coverage.info").open() as lines:
        hit, found, missed = coverage(lines, packages)
    missing = sorted(name for name in packages.values() if name not in OMITTED and not found[name])
    if missing:
        for name in missing:
            print(f"- {name} missing executable lines or instrumentation")
        return 1

    print("\n| Crate | Executed | Executable | Coverage | Tests passed |")
    print("|---|---:|---:|---:|---:|")
    for name in sorted(packages.values()):
        if name not in OMITTED:
            row(name, hit[name], found[name], passed[name])
    row("Total", sum(hit.values()), sum(found.values()), sum(passed.values()))
    print("\nTest totals include excluded crates. Zero means no passing tests in that crate's own binaries.")
    print("\n### Largest uncovered files\n\n| Missed lines | File |\n|---:|---|")
    for path in sorted(missed, key=missed.get, reverse=True)[:10]:
        if missed[path]:
            print(f"| {missed[path]} | `{path.relative_to(Path.cwd())}` |")
    return 0


if __name__ == "__main__":
    if sys.argv[1:] == ["--exclude"]:
        print(EXCLUDE)
    else:
        try:
            sys.exit(main())
        except (OSError, ValueError) as error:
            print(f"Coverage unavailable. {error}")
            sys.exit(1)
