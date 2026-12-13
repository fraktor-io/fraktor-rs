#!/usr/bin/env python3
"""Runs the ledger tools and the Rust domain model on the same seeded nodes and
compares their verdicts.

    uv run --with pyyaml python3 tools/ledger-domain/differential.py --seed 1 --count 20000

The Python side builds each node as the dict the ledger loader would give and
calls rollup.not_built_problems, rollup.is_done, ledger_node_check._check_counts
and check_needs.green_goals. The Rust side reads the same lines through
`ledger-domain-verdicts`. Exits 1 on the first disagreement, and when the goal
gate (rollup) and the ledger check (_check_counts) reject different records (#1611).
"""

import argparse
import collections
import os
import random
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "ledger", "tools"))

import check_needs  # noqa: E402
import ledger_node_check  # noqa: E402
import rollup  # noqa: E402

COUNT_VALUES = {"absent": None, "null": None, "true": True, "str": "3"}
NAMES = {"a": "a", "b": "b", "c": "c", "pa": " a", "blank": "  "}
ROLLUP_CODES = [
    ("triage がマッピングでない", "triage_not_mapping"),
    ("cases がマッピングでない", "cases_not_mapping"),
    ("triage.kind が not_built でない", "triage_kind"),
    ("triage.reason が空", "triage_reason"),
    ("cases.not_built が空", "not_built_empty"),
    ("cases.ported が整数の 0 でない", "ported_not_zero"),
    ("cases.passing が整数の 0 でない", "passing_not_zero"),
    ("cases.total が正の整数でない", "total_not_positive"),
    ("cases.not_built の件数が cases.total と違う", "total_differs_from_records"),
    ("全件を作らないノードに cases.excluded がある", "excluded_on_not_built"),
    ("cases.not_built が配列でない", "not_built_not_list"),
    ("cases.not_built[", "invalid_not_built"),
    ("cases.not_built のケース名が重複", "not_built_duplicate"),
    ("cases.excluded が配列でない", "excluded_not_list"),
    ("cases.excluded[", "unapproved_excluded"),
    ("cases.excluded のケース名が重複", "excluded_duplicate"),
    ("除外と作らないに同じケース名", "cross_duplicate"),
    ("cases.total と cases.ported と cases.passing が負", "negative"),
    ("cases.ported と cases.passing が一致しない", "ported_passing"),
    ("cases の件数が合わない", "sum_mismatch"),
    ("cases.total と cases.ported と cases.passing が整数でない", "not_integers"),
]
COUNT_CODES = [
    ("cases.total must be an integer or null", "total_type"),
    ("cases.ported must be an integer or null", "ported_type"),
    ("cases.passing must be an integer or null", "passing_type"),
    ("cases counts must not be negative", "negative"),
    ("cases.ported must be an integer; the ledger equation", "ported_required"),
    ("exceeds cases.total", "ported_over_total"),
    ("exceeds cases.ported", "passing_over_ported"),
    ("cases.ported is ", "ported_equation"),
    ("a green node needs integer", "green_ints"),
    ("a green node needs cases.passing ==", "green_passing"),
    ("cases.excluded has an unapproved", "excluded_unapproved"),
    ("cases.not_built has an unapproved", "not_built_unapproved"),
    ("a green node needs cases.total ==", "green_sum"),
    ("is below the carried count", "below_carried"),
    ("counted tests under #[ignore]", "green_ignored"),
]
# The Rust test files the nodes name, one per number of counted tests under #[ignore].
TEST_FILE = "crates/c/tests/s{}.rs"


def codes(messages, table):
    counter = collections.Counter()
    for message in messages:
        code = next((c for text, c in table if text in message), None)
        if code is None:
            raise SystemExit(f"no code for message {message!r}")
        counter[code] += 1
    return ",".join(sorted(f"{c}*{n}" for c, n in counter.items())) or "-"


def gen_record(rng):
    if rng.random() < 0.05:
        return "notdict"
    good = rng.random() < 0.75
    name = rng.choice(["a", "b", "c"] if good else ["a", "b", "c", "pa", "blank", "-"])
    pick = lambda ok, bad: ok if good or rng.random() < 0.5 else bad  # noqa: E731
    return "/".join(
        [
            name,
            pick("t", rng.choice(["-", "blank"])),
            pick("t", rng.choice(["-", "blank"])),
            pick("ok", "-"),
            pick("ok", rng.choice(["-", "bad"])),
        ]
    )


def gen_list(rng):
    roll = rng.random()
    if roll < 0.25:
        return "absent"
    if roll < 0.30:
        return rng.choice(["null", "emptymap", "str"])
    return "list:" + ";".join(gen_record(rng) for _ in range(rng.choice([0, 1, 1, 2, 2, 3])))


def listed(value):
    return len([r for r in value[5:].split(";") if r]) if value.startswith("list:") else 0


def gen_count(rng, anchor):
    roll = rng.random()
    if roll < 0.7:
        return f"i:{anchor}"
    if roll < 0.85:
        return f"i:{anchor + rng.choice([-1, 1])}"
    return rng.choice(["absent", "null", "true", "str", "i:-1", "i:0"])


def gen_node(rng):
    status = rng.choice(["green"] * 4 + ["not_built"] * 3 + ["do_not_port", "red", "absent"])
    triage = rng.choice(["nb,text"] * 4 + ["absent", "notmap", "other,text", "nb,blank", "nb,absent"])
    cases = rng.choice(["map"] * 8 + ["absent", "notmap"])
    excluded = gen_list(rng)
    not_built = gen_list(rng)
    if status == "not_built" and rng.random() < 0.6:
        excluded = rng.choice(["absent", "list:", "null"])
    passing = rng.choice([0, 1, 2, 3]) if status != "not_built" else 0
    total = passing + listed(excluded) + listed(not_built)
    ported = passing
    computed = rng.choice([str(ported)] * 4 + ["none", str(ported + 1)])
    tokens = [
        f"status={status}",
        f"triage={triage}",
        f"cases={cases}",
        f"total={gen_count(rng, total)}",
        f"ported={gen_count(rng, ported)}",
        f"passing={gen_count(rng, passing)}",
        f"excluded={excluded}",
        f"not_built={not_built}",
        f"carried={rng.choice([0, 0, 1, 2, 4])}",
        f"computed={computed}",
        f"unstarted={rng.choice([0, 1])}",
        f"ignored={rng.choice([0, 0, 0, 1, 2])}",
    ]
    return " ".join(tokens)


def to_count(value):
    return int(value[2:]) if value.startswith("i:") else COUNT_VALUES[value]


def to_record(value):
    if value == "notdict":
        return "x"
    name, reason, alternative, by, at = value.split("/")
    record = {}
    if name != "-":
        record["name"] = NAMES[name]
    for key, v in (("reason", reason), ("alternative", alternative)):
        if v != "-":
            record[key] = "r" if v == "t" else "  "
    if by == "ok":
        record["approved_by"] = "owner"
    if at != "-":
        record["approved_at"] = "2026-11-25" if at == "ok" else "2026-13-40"
    return record


def to_list(value):
    if value.startswith("list:"):
        return [to_record(r) for r in value[5:].split(";") if r]
    return {"null": None, "emptymap": {}, "str": "x"}[value]


def write_test_files(root, most):
    """One main test file per count of ignored tests: that many under #[ignore], and one plain test."""
    for ignored in range(most + 1):
        path = Path(root) / TEST_FILE.format(ignored)
        path.parent.mkdir(parents=True, exist_ok=True)
        tests = [f'#[test]\n#[ignore = "u"]\nfn ignored_{i}() {{}}\n' for i in range(ignored)]
        path.write_text("".join(tests) + "#[test]\nfn plain() {}\n", encoding="utf-8")


def to_node(line):
    fields = dict(token.split("=", 1) for token in line.split())
    node = {"id": "n", "rust": {"test_file": TEST_FILE.format(int(fields["ignored"]))}}
    if fields["status"] != "absent":
        node["status"] = fields["status"]
    triage = fields["triage"]
    if triage == "notmap":
        node["triage"] = "x"
    elif triage != "absent":
        kind, reason = triage.split(",")
        node["triage"] = {"kind": "not_built" if kind == "nb" else "green"}
        if reason != "absent":
            node["triage"]["reason"] = "r" if reason == "text" else "  "
    if fields["cases"] == "notmap":
        node["cases"] = "x"
    elif fields["cases"] == "map":
        cases = {}
        for key in ("total", "ported", "passing"):
            if fields[key] != "absent":
                cases[key] = to_count(fields[key])
        for key in ("excluded", "not_built"):
            if fields[key] != "absent":
                cases[key] = to_list(fields[key])
        # The carried cases live in the main test file, so none is an external counted test.
        carried = int(fields["carried"])
        if carried:
            cases["carried"] = [
                {"name": f"carried {i}", "rust_test": node["rust"]["test_file"]} for i in range(carried)
            ]
        node["cases"] = cases
    computed = None if fields["computed"] == "none" else int(fields["computed"])
    return node, computed, fields["unstarted"] == "1", int(fields["carried"])


def python_verdict(line, root):
    node, computed, unstarted, carried = to_node(line)
    cases = node.get("cases") if isinstance(node.get("cases"), dict) else {}
    errors = []
    ledger_node_check._check_counts(
        node, cases, computed, None, "", errors, carried_count=carried, candidate=False, unstarted=unstarted
    )
    ignored = rollup.ignore_problems(node, root)
    # The green check on #[ignore] (#1609) lives in check_node, which also checks the
    # ledger equation against the test files; only its #[ignore] message is compared.
    errors += [e for e in ledger_node_check.check_node(node, root, root / "pekko", True) if "under #[ignore]" in e]
    return (
        f"rollup={codes(rollup.not_built_problems(node), ROLLUP_CODES)} ignored={len(ignored)} "
        f"done={int(rollup.is_done(node, root))} counts={codes(errors, COUNT_CODES)}"
    )


def record_rule_gaps(line, rollup_codes, count_codes):
    """The record lists the goal gate and the ledger check judge differently (#1611).

    Only a green node with integer counts and a not_built list is compared: there
    rollup.mixed_not_built_problems reads each list record by record, and
    _check_counts reads it through _approved_names. A list either rejects for an
    invalid record or a repeated name must be rejected by the other too.
    """
    fields = dict(token.split("=", 1) for token in line.split())
    if (
        fields["status"] != "green"
        or fields["cases"] != "map"
        or "green_ints" in count_codes
        or not fields["not_built"].startswith("list:")
    ):
        return []
    gaps = []
    for kind, rollup_rejects, count_rejects in (
        ("not_built", {"invalid_not_built", "not_built_duplicate"}, "not_built_unapproved"),
        ("excluded", {"unapproved_excluded", "excluded_duplicate"}, "excluded_unapproved"),
    ):
        if not fields[kind].startswith("list:"):
            continue
        by_rollup, by_counts = bool(rollup_codes & rollup_rejects), count_rejects in count_codes
        if by_rollup and not by_counts:
            gaps.append(f"rollup_only_rejects_{kind}")
        if by_counts and not by_rollup:
            gaps.append(f"counts_only_rejects_{kind}")
    return gaps


def python_goal(members, nodes, root):
    goal_nodes = [dict(node, goal="G", id=f"m{i}") for i, node in enumerate(nodes)]
    lineage = {f"m{i}": ["x"] for i, (_, ok) in enumerate(members) if not ok}
    return f"complete={int('G' in check_needs.green_goals(goal_nodes, lineage, root))}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--count", type=int, default=20000)
    ap.add_argument("--binary", default=None, help="a built ledger-domain-verdicts")
    args = ap.parse_args()
    rng = random.Random(args.seed)
    workspace = tempfile.TemporaryDirectory()
    root = Path(workspace.name)
    write_test_files(root, 2)
    (root / "pekko").mkdir()
    lines, expected = [], []
    done_lines = [l for l in (gen_node(rng) for _ in range(args.count))]
    for line in done_lines:
        lines.append("node " + line)
        expected.append(python_verdict(line, root))
    for _ in range(args.count // 10):
        picked = rng.sample(done_lines, rng.choice([1, 1, 2, 3, 5]))
        lineage = [rng.random() < 0.9 for _ in picked]
        nodes = [to_node(l)[0] for l in picked]
        done = [rollup.is_done(n, root) for n in nodes]
        lines.append("goal " + " ".join(f"{int(d)}{int(ok)}" for d, ok in zip(done, lineage)))
        expected.append(python_goal(list(zip(done, lineage)), nodes, root))
    command = (
        [args.binary]
        if args.binary
        else [
            "cargo",
            "run",
            "--quiet",
            "--release",
            "--manifest-path",
            os.path.join(os.path.dirname(os.path.abspath(__file__)), "Cargo.toml"),
        ]
    )
    got = subprocess.run(command, input="\n".join(lines) + "\n", capture_output=True, text=True, check=True)
    actual = got.stdout.splitlines()
    if len(actual) != len(expected):
        raise SystemExit(f"{len(actual)} verdicts for {len(expected)} lines: {got.stderr}")
    for line, want, have in zip(lines, expected, actual):
        if want != have:
            print(f"differs on: {line}\n  python: {want}\n  rust:   {have}")
            return 1
    summary = collections.Counter()
    hits = collections.Counter()
    gaps = collections.Counter()
    for line, want in zip(lines, expected):
        if not line.startswith("node"):
            summary["goal_complete" if want == "complete=1" else "goal_incomplete"] += 1
            continue
        fields = dict(part.split("=", 1) for part in want.split())
        rollup_codes = {c.split("*")[0] for c in fields["rollup"].split(",") if c != "-"}
        count_codes = {c.split("*")[0] for c in fields["counts"].split(",") if c != "-"}
        hits.update(f"rollup:{c}" for c in rollup_codes)
        hits.update(f"counts:{c}" for c in count_codes)
        summary["done" if fields["done"] == "1" else "not_done"] += 1
        summary["counts_clean" if not count_codes else "counts_problem"] += 1
        gaps.update(record_rule_gaps(line[len("node ") :], rollup_codes, count_codes))
    missing = [f"rollup:{c}" for _, c in ROLLUP_CODES if not hits[f"rollup:{c}"]] + [
        f"counts:{c}" for _, c in COUNT_CODES if not hits[f"counts:{c}"]
    ]
    print(f"seed {args.seed}: {len(lines)} lines agree; {dict(sorted(summary.items()))}")
    print(f"  fewest hits per problem code: {sorted(hits.items(), key=lambda kv: kv[1])[:4]}")
    if missing:
        print(f"  no generated node reaches: {missing}")
        return 1
    if gaps:
        print(f"  the goal gate and the ledger check judge records differently (#1611): {dict(sorted(gaps.items()))}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
