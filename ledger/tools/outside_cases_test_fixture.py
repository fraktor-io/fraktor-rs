"""Shared repository fixture for the three #225 command-line contracts."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml
from verify_red_test import BASELINE_TAG, TOOLS, fixture_env, prepare_baseline_source, write

MAIN = "crates/c/tests/s.rs"
OUTSIDE = "cases_outside_test_file"
NAMES = ("a_test::a_overflow", "b_test::b_overflow")
BROKEN = (
    "missing_file",
    "duplicate",
    "ghost",
    "removed",
    "main_file",
    "integer",
    "lowered",
    "ghost_in_comment",
    "null",
    "missing_test_key",
    "wrong_heading",
    "detached_comment",
    "unconnected_module",
    "unreported_auxiliary",
    "wrong_partial_count",
    "duplicate_auxiliary",
    "unknown_auxiliary",
    "missing_reason",
    "integer_deduction",
    "excluded_overlap",
    "not_built_overlap",
    "carried_overlap",
    "main_overlap",
    "ported_above_total",
    "duplicate_key",
)
# Guard-specific diagnostic substrings for every BROKEN variant across all 3 entry points (A9/L2).
BROKEN_EVIDENCE = {
    "missing_file": ("missing_test.rs", "does not exist"),
    "duplicate": ("duplicates the case", "duplicates the function"),
    "ghost": ("ghost", "does not match the comment", "not a case of the original"),
    "removed": ("cases.ported", "ledger equation"),
    "main_file": (MAIN, "main test file"),
    "integer": (OUTSIDE, "must be an array"),
    "lowered": ("cases.total", "ported + approved excluded + approved not_built"),
    "ghost_in_comment": ("ghost", "not a case of the original"),
    "null": (OUTSIDE, "must be an array"),
    "missing_test_key": (f"rust.{OUTSIDE}[0].test", "non-empty string"),
    "wrong_heading": ("does not match the comment",),
    "detached_comment": ("does not match the comment", "None"),
    "unconnected_module": ("copy_test.rs", "exactly one module path"),
    "unreported_auxiliary": ("cases.ported", "ledger equation"),
    "wrong_partial_count": ("cases.ported", "ledger equation"),
    "duplicate_auxiliary": ("listed twice",),
    "unknown_auxiliary": ("missing", "does not match exactly one test function"),
    "missing_reason": ("reason", "decision record"),
    "integer_deduction": ("tests_not_counted", "must be an array"),
    "excluded_overlap": ("both", "cases.excluded"),
    "not_built_overlap": ("both", "cases.not_built"),
    "carried_overlap": ("both", "cases.carried"),
    "main_overlap": ("counted in the main file",),
    "ported_above_total": ("exceeds cases.total",),
    "duplicate_key": ("duplicate",),
}
PLAIN = ("omitted", "empty")
VALID = ("outside", *PLAIN, "all_in_main", "auxiliary", "carried_external", "carried_main")
SCALA = """class S extends PekkoSpec {
  "A" must {
    "normal" in { }
    "overflow" in { }
  }
  "B" must {
    "normal" in { }
    "overflow" in { }
  }
}
"""


def rust_test(comment, name):
    return f"{comment}\n#[test]\nfn {name}() {{}}\n"


def write_crate(root, variant):
    crate = root / "crates/c"
    write(root / "Cargo.toml", '[workspace]\nmembers = ["crates/c"]\nresolver = "2"\n')
    write(crate / "Cargo.toml", '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2021"\n')
    write(crate / "src/lib.rs", "#[cfg(test)]\nmod a_test;\n#[cfg(test)]\nmod b_test;\n")
    write(root / "scripts/aislop-check-bootstrap.mjs", "process.exit(0);\n")
    outside = []
    main = ""
    for group in ("A", "B"):
        letter = group.lower()
        name = f"{letter}_overflow"
        path = f"crates/c/src/{letter}_test.rs"
        comment = "// A must: overflow" if group == "A" else '// under "B must"\n// "overflow"'
        write(root / path, rust_test(comment, name))
        outside.append({"case": f"{group} must: overflow", "file": path, "test": name})
        main += rust_test(f"// {group} must: normal", f"{letter}_normal")
        if variant == "all_in_main":
            main += rust_test(comment, name)
    return main, outside


def configure_outside(root, variant, rust, outside):
    first = outside[0]
    files = {
        "missing_file": "crates/c/src/missing_test.rs",
        "main_file": MAIN,
        "unconnected_module": "crates/c/src/copy_test.rs",
    }
    if variant in files:
        first["file"] = files[variant]
        if variant == "unconnected_module":
            shutil.copy(root / "crates/c/src/a_test.rs", root / first["file"])
    elif variant == "duplicate":
        outside.append(first.copy())
    elif variant in ("ghost", "ghost_in_comment"):
        first["case"] = "A must: ghost"
        if variant == "ghost_in_comment":
            write(root / first["file"], rust_test("// A must: ghost", first["test"]))
    elif variant in ("integer", "null"):
        rust[OUTSIDE] = 2 if variant == "integer" else None
    elif variant == "missing_test_key":
        del first["test"]
    elif variant == "wrong_heading":
        write(root / first["file"], rust_test("// XA must: overflow", first["test"]))
    elif variant == "detached_comment":
        write(root / first["file"], rust_test("// A must: overflow", "other") + rust_test("", first["test"]))


def configure_auxiliary(rust, variant):
    deduction = dict(test="auxiliary", kind="auxiliary", reason="#225 extra regression check")
    if variant == "unknown_auxiliary":
        deduction["test"] = "missing"
    elif variant == "missing_reason":
        del deduction["reason"]

    reported = {"integer_deduction": 1, "duplicate_auxiliary": [deduction, deduction.copy()]}
    if variant != "unreported_auxiliary":
        rust["tests_not_counted"] = reported.get(variant, [deduction])


def configure_carried(root, ledger, cases, first, main, variant):
    path = MAIN
    name = "A must: normal"
    if variant == "carried_external":
        path = "crates/c/tests/carried.rs"
        write(root / path, rust_test("// A must: normal", "a_normal"))
        main = main.replace(rust_test("// A must: normal", "a_normal"), "")
    elif variant == "carried_overlap":
        name, path = first["case"], first["file"]
    cases["carried"] = [
        {
            "name": name,
            "from": "Old.scala",
            "source": "S.scala L2-5",
            "rust_test": path,
            "verified_against": BASELINE_TAG,
            "evidence": "1 passed",
        }
    ]
    ledger["retired"] = [
        {
            "id": "Old.scala",
            "cases": {"ported": 1},
            "retired": {"at": "2026-11-20", "reason": "moved to S", "successor": "S.scala"},
        }
    ]
    return main


def fixture_ledger(root, variant, main, outside):
    source = SCALA
    cases = dict(total=4, ported=4, passing=4, excluded=[])
    rust = {"crate": "c", "test_file": MAIN, OUTSIDE: outside}
    node = dict(id="S.scala", status="green", verified_against=BASELINE_TAG, rust=rust, cases=cases)
    ledger = {"nodes": [node]}
    configure_outside(root, variant, rust, outside)
    first = outside[0]
    if variant in ("removed", "lowered", "all_in_main", "wrong_partial_count"):
        del rust[OUTSIDE]
        if variant == "lowered":
            cases.update(ported=2, passing=2)
        if variant == "wrong_partial_count":
            node.update(status="unported", verified_against=None)
            cases.update(ported=1, passing=1)
    elif variant in (
        "auxiliary",
        "unreported_auxiliary",
        "duplicate_auxiliary",
        "unknown_auxiliary",
        "missing_reason",
        "integer_deduction",
    ):
        configure_auxiliary(rust, variant)
        main += rust_test("// Supplementary check", "auxiliary")
    elif variant in ("excluded_overlap", "not_built_overlap"):
        item = dict(name=first["case"], reason="fixture", approved_by="tester", approved_at="2026-11-20")
        if variant == "not_built_overlap":
            item["alternative"] = "type-level check"
            cases["not_built"] = [item]
        else:
            cases["excluded"] = [item]
        node.update(status="unported", verified_against=None)
    elif variant in ("carried_external", "carried_main", "carried_overlap"):
        main = configure_carried(root, ledger, cases, first, main, variant)
    elif variant in ("main_overlap", "ported_above_total"):
        main += rust_test("// A must: overflow", "second_overflow")
        cases.update(ported=5, passing=5)
        if variant == "main_overlap":
            cases["total"] = 5
        else:
            node.update(status="unported", verified_against=None)
    elif variant in PLAIN:
        names = ("one", "two", "three", "four")
        source = "class S extends PekkoSpec {\n" + "".join(f'  "{n}" in {{ }}\n' for n in names) + "}\n"
        main = "".join(rust_test(f'// "{n}"', n) for n in names)
        if variant == "empty":
            rust[OUTSIDE] = []
        else:
            del rust[OUTSIDE]
    return ledger, main, source


def workspace(root, variant):
    crate = root / "crates/c"
    main, outside = write_crate(root, variant)
    ledger, main, source = fixture_ledger(root, variant, main, outside)
    if variant == "similar_names":
        for entry, old, new in zip(outside, ("a", "b"), ("frequency_sketch", "fast_frequency_sketch")):
            path = root / entry["file"]
            entry["test"] = f"{new}_overflow"
            write(path, path.read_text().replace(f"{old}_overflow", entry["test"]))
    if variant in (*PLAIN, "all_in_main"):
        write(crate / "src/lib.rs", "\n")
        for filename in ("a_test.rs", "b_test.rs"):
            (crate / "src" / filename).unlink()
    write(root / MAIN, main)
    write(root / "pekko/S.scala", source)
    baseline = prepare_baseline_source(root)
    write(root / "ledger/nodes.yaml", yaml.safe_dump(ledger, sort_keys=False))
    if variant == "duplicate_key":
        path = root / "ledger/nodes.yaml"
        write(path, path.read_text().replace(f"    {OUTSIDE}:", f"    {OUTSIDE}: 2\n    {OUTSIDE}:"))
    write(root / "response", f"node: S.scala\ncrate: c\ntest_file: {MAIN}\n")

    # Run the fixture's dependency-free Rust tests, recording libtest invocations.
    # The dedicated syn_checker suite covers the external checker's behavior.
    cargo = root / "bin/cargo"
    write(
        cargo,
        """#!/bin/sh
echo "$*" >> cargo.log
if [ "$1" = run ]; then exit 0; fi
exec "$FIXTURE_CARGO" "$@"
""",
    )
    cargo.chmod(0o755)
    return fixture_env(
        PATH=str(cargo.parent) + os.pathsep + os.environ["PATH"],
        FIXTURE_CARGO=shutil.which("cargo"),
        PEKKO_BASELINE_FILE=str(baseline),
        PEKKO_ORIGINAL_ROOT=str(root / "pekko"),
        TAKT_PREVIOUS_RESPONSE_FILE=str(root / "response"),
    )


def _assert_broken_diagnostic(test, variant, diagnostic):
    test.assertEqual(set(BROKEN_EVIDENCE), set(BROKEN))
    if variant != "duplicate_key":
        test.assertIn("S.scala", diagnostic)
    for needle in BROKEN_EVIDENCE[variant]:
        test.assertIn(needle.lower(), diagnostic.lower(), (variant, needle, diagnostic))


def exercise(test, tool, root, variant):
    env = workspace(root, variant)
    ledger = root / "ledger/nodes.yaml"
    before = ledger.read_bytes()
    saved = root / ".fraktor-state/already-green-result.json"
    write(saved, '{"classification":"already_green","reason":"stale"}')
    args = ["check-ledger"] if tool == "pekko_baseline" else []
    proc = subprocess.run(
        [sys.executable, str(TOOLS / f"{tool}.py"), *args], cwd=root, env=env, text=True, capture_output=True
    )
    test.assertEqual(ledger.read_bytes(), before)
    broken = variant in BROKEN
    if tool == "pekko_baseline":
        test.assertEqual(proc.returncode, int(broken), proc.stdout + proc.stderr)
        if broken:
            _assert_broken_diagnostic(test, variant, proc.stdout + proc.stderr)
        return
    test.assertEqual(proc.returncode, 0, proc.stderr)
    result = json.loads(proc.stdout)
    if tool == "verify_red":
        classification = "ledger_rejected" if broken else "manual_verification_required"
        if variant in PLAIN:
            classification = "already_green"
        if variant == "all_in_main":
            classification = "unexpected_pass"
        test.assertEqual(result["classification"], classification)
        test.assertEqual(json.loads(saved.read_text())["classification"], classification)
        if broken:
            _assert_broken_diagnostic(test, variant, result.get("detail", ""))
        if classification in ("manual_verification_required", "ledger_rejected"):
            test.assertFalse((root / "cargo.log").exists(), "verify_red ran cargo")
    else:
        test.assertIs(result["all_pass"], not broken)
        if broken:
            test.assertIs(result.get("ledger_rejected"), True, result)
            _assert_broken_diagnostic(test, variant, result.get("detail", ""))
        else:
            for gate in ("test", "clippy", "fmt", "syn_checker", "aislop"):
                test.assertEqual(result["gates"][gate]["result"], "pass")
            if variant in ("outside", "similar_names"):
                calls = (root / "cargo.log").read_text().splitlines()
                test.assertIn("test -p c --lib -- --list", calls)
                names = (
                    NAMES
                    if variant == "outside"
                    else ("a_test::frequency_sketch_overflow", "b_test::fast_frequency_sketch_overflow")
                )
                for name in names:
                    test.assertEqual(calls.count(f"test -p c --lib {name} -- --exact"), 1)


def check_outside_cases(tool):
    class Matrix(unittest.TestCase):
        def runTest(self):
            for variant in (*VALID, *BROKEN):
                with self.subTest(tool=tool, variant=variant), tempfile.TemporaryDirectory() as tmp:
                    exercise(self, tool, Path(tmp), variant)
            if tool == "pekko_baseline":
                for mode in ("unprepared", "wrong_commit", "explicit_bad_path"):
                    with self.subTest(source=mode), tempfile.TemporaryDirectory() as tmp:
                        check_source(self, Path(tmp), mode)
            if tool == "verify_green":
                with self.subTest(variant="similar_names"), tempfile.TemporaryDirectory() as tmp:
                    exercise(self, tool, Path(tmp), "similar_names")
                for mode in ("node", "crate", "crate_with_response"):
                    with self.subTest(scope=mode), tempfile.TemporaryDirectory() as tmp:
                        green_scope(self, Path(tmp), mode)
                for mode in ("missing", "wrong_module", "zero", "ignored", "cargo_failure"):
                    with self.subTest(evidence=mode), tempfile.TemporaryDirectory() as tmp:
                        green_evidence(self, Path(tmp), mode)

    result = unittest.TextTestRunner().run(Matrix())
    assert result.wasSuccessful(), f"{tool} outside-case contract failed"


def green_evidence(test, root, mode):
    env = workspace(root, "outside")
    # Simulate a registry/execution discrepancy while keeping the Rust files valid.
    wrapper = root / "bin/cargo"
    special = {
        "cargo_failure": ("test\\ -p\\ c", "exit 1"),
        "missing": ("*--list", 'echo "b_test::b_overflow: test"'),
        "wrong_module": ("*--list", 'echo "other::a_overflow: test"; echo "b_test::b_overflow: test"'),
        "zero": ("*--exact", 'echo "test result: ok. 0 passed; 0 failed; 0 ignored; 2 filtered out"'),
        "ignored": ("*--exact", 'echo "test result: ok. 0 passed; 0 failed; 1 ignored; 1 filtered out"'),
    }
    pattern, response = special[mode]
    script = wrapper.read_text().replace(
        'exec "$FIXTURE_CARGO"', f'case "$*" in {pattern}) {response}; exit 0;; esac\nexec "$FIXTURE_CARGO"'
    )
    write(wrapper, script)
    proc = subprocess.run(
        [sys.executable, str(TOOLS / "verify_green.py")], cwd=root, env=env, capture_output=True, text=True, check=True
    )
    result = json.loads(proc.stdout)
    test.assertIs(result["all_pass"], False)
    if mode in ("missing", "wrong_module"):
        test.assertIs(result.get("ledger_rejected"), True)
    elif mode == "cargo_failure":
        test.assertIs(result.get("ledger_rejected"), False)


def check_source(test, root, mode):
    env = workspace(root, "outside")
    args = ["check-ledger"]
    if mode == "explicit_bad_path":
        args += ["--pekko", str(root / "missing")]
    elif mode == "unprepared":
        env["PEKKO_ORIGINAL_ROOT"] = str(root / "missing")
    else:
        prepare_baseline_source(root, current=False)
    proc = subprocess.run(
        [sys.executable, str(TOOLS / "pekko_baseline.py"), *args], cwd=root, env=env, text=True, capture_output=True
    )
    test.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)


def green_scope(test, root, mode):
    env = workspace(root, "outside")
    ledger = root / "ledger/nodes.yaml"
    data = yaml.safe_load(ledger.read_text())
    data["nodes"].append(
        dict(
            id="Broken.scala",
            status="green",
            verified_against=BASELINE_TAG,
            cases=dict(total=1, ported=1, passing=1),
            rust={"crate": "c", "test_file": "crates/c/tests/broken.rs", OUTSIDE: 2},
        )
    )
    write(ledger, yaml.safe_dump(data))
    if mode == "crate":
        args = ["--crate", "c"]
    elif mode == "crate_with_response":
        args = ["--crate", "c", "--response", "response"]
    else:
        args = ["--response", "response"]
    proc = subprocess.run(
        [sys.executable, str(TOOLS / "verify_green.py"), *args],
        cwd=root,
        env=env,
        text=True,
        capture_output=True,
        check=True,
    )
    result = json.loads(proc.stdout)
    test.assertIs(result["all_pass"], mode == "node", (mode, result))
    if mode in ("crate", "crate_with_response"):
        test.assertIs(result.get("ledger_rejected"), True, (mode, result))
        test.assertIn("Broken.scala", result.get("detail", ""), (mode, result))
