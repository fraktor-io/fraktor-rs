#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Runs the Quint PR shard planners and the Rust domain model on the same
seeded cases and compares their verdicts.

    python3 tools/quint-shards-domain/differential.py --seed 1 --count 5000 \
        --binary tools/quint-shards-domain/target/release/quint-shards-verdicts

The Python side calls quint_pr_shards.checks_all, partition and validate and
quint_empty_shards.empty_shards on random registrations and changed paths. The
Rust side gets the same cases as indices: a split is the shard of each spec,
as the LPT split of mbt_registry.shard_quint_specs gives it on
quint_empty_shards.SHARDS shards. Exits 1 on the first disagreement, and when
a kind of verdict never occurs (#2620).
"""

import argparse
import collections
import random
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import mbt_registry  # noqa: E402
import quint_empty_shards  # noqa: E402
import quint_pr_shards  # noqa: E402

PATHS = (
    ".github/workflows/quint-verify.yml",
    "quint-verify.json",
    "quint-verify/a.json",
    "scripts/mbt_registry.py",
    "scripts/quint_changes.py",
    "scripts/quint_empty_shards.py",
    "scripts/quint_pr_shards.py",
    "crates/a/specs/a.qnt",
    "crates/a/src/lib.rs",
    "docs/a.md",
)
TIMEOUTS = (None, 30, 45, 60, 90, 120)
SHARDS = quint_empty_shards.SHARDS


def specs_of(rng):
    specs = []
    for i in range(rng.randint(0, 20)):
        spec = {"spec": f"crates/x/specs/s{i}.qnt"}
        for key in ("timeout_sec", "full_timeout_sec"):
            value = rng.choice(TIMEOUTS)
            if value is not None:
                spec[key] = value
        specs.append(spec)
    return specs


def split_of(specs, groups):
    shard = {row["spec"]: index for index, group in enumerate(groups) for row in group}
    return [shard[spec["spec"]] for spec in specs]


def lpt_split(specs):
    return split_of(specs, [mbt_registry.shard_quint_specs(specs, i, SHARDS) for i in range(SHARDS)])


def numbers(values):
    return ",".join(str(int(value)) for value in values) or "-"


def cases(rng, count):
    for _ in range(count):
        kind = rng.choice(("checks", "agrees", "empty"))
        if kind == "checks":
            changed = {path for path in PATHS if rng.random() < 0.2}
            registry = quint_pr_shards.quint_changes.classify(changed)[1]
            workflow = ".github/workflows/quint-verify.yml" in changed
            expect = quint_pr_shards.checks_all(changed)
            yield kind, f"checks {int(registry)} {int(workflow)}", f"all={int(expect)}"
            continue
        specs = specs_of(rng)
        if kind == "agrees":
            if not specs:
                continue
            all_specs = rng.random() < 0.5
            mine = quint_pr_shards.partition(specs, all_specs)
            planned_all, planned = all_specs, [list(group) for group in mine]
            change = rng.choice(("same", "flag", "spec"))
            if change == "flag":
                planned_all = not all_specs
                planned = quint_pr_shards.partition(specs, planned_all)
            if change == "spec":
                row = rng.choice([row for group in planned for row in group])
                source = next(group for group in planned if row in group)
                source.remove(row)
                planned[rng.choice([i for i in range(SHARDS) if planned[i] is not source])].append(row)
            try:
                quint_pr_shards.validate(mine, all_specs, quint_pr_shards.fingerprint(planned, planned_all))
                expect = 1
            except ValueError:
                expect = 0
            yield (
                f"agrees-{expect}",
                f"agrees {int(planned_all)} {numbers(split_of(specs, planned))} "
                f"{int(all_specs)} {numbers(split_of(specs, mine))}",
                f"agrees={expect}",
            )
        else:
            names = {spec["spec"] for spec in specs}
            selected = {name for name in sorted(names) if rng.random() < rng.choice((0.1, 0.5, 1.0))}
            empty = quint_empty_shards.empty_shards(specs, selected)
            yield (
                f"empty-{len(empty)}",
                f"empty {numbers(lpt_split(specs))} {numbers(spec['spec'] in selected for spec in specs)}",
                numbers(shard in empty for shard in range(1, SHARDS + 1)),
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument(
        "--binary", type=Path, default=ROOT / "tools/quint-shards-domain/target/release/quint-shards-verdicts"
    )
    args = parser.parse_args()
    generated = list(cases(random.Random(args.seed), args.count))
    result = subprocess.run(
        [str(args.binary)],
        input="".join(line + "\n" for _, line, _ in generated),
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        print(f"the Rust model failed: {result.stderr.strip()}", file=sys.stderr)
        return 1
    answers = result.stdout.splitlines()
    if len(answers) != len(generated):
        print(f"the Rust model answered {len(answers)} of {len(generated)} cases", file=sys.stderr)
        return 1
    kinds = collections.Counter()
    for (kind, line, expect), answer in zip(generated, answers):
        if answer != expect:
            print(f"differs on: {line}\n  Python: {expect}\n  Rust:   {answer}", file=sys.stderr)
            return 1
        kinds[kind] += 1
    wanted = {"checks", "agrees-0", "agrees-1"} | {f"empty-{n}" for n in range(SHARDS + 1)}
    missing = sorted(wanted - kinds.keys())
    if missing:
        print(f"no case of {missing} in {sum(kinds.values())} cases", file=sys.stderr)
        return 1
    print(f"seed {args.seed}: {sum(kinds.values())} cases agree: {dict(sorted(kinds.items()))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
