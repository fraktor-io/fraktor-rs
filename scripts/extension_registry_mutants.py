#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the extension registry model or apply production mutations to a copy of the Git index."""

import argparse
import json
import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from quint_fixtures import ROOT
from quint_fixtures.extension_registry import FIXTURE

REGISTRY = Path("crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs")
PROPERTY = "mixed_requests_create_at_most_once_and_agree"
STARTUP_PROPERTY = "startup_columns_deduplicate_and_stop_at_first_failure"
REGISTER = "    let (existing, displaced) = self.entries.with(|entries| match entries.entry(key) {"


def verify(spec: Path, max_steps: int, label: str, expected: str) -> None:
    command = [
        "heavy-queue",
        "run",
        "--kind",
        "apalache",
        "--",
        "timeout",
        "300",
        "/usr/bin/time",
        "-p",
        str(ROOT / "node_modules/.bin/quint"),
        "verify",
        str(spec),
        "--main=extension_registry",
        "--invariant=invariant",
        f"--max-steps={max_steps}",
        "--verbosity=3",
    ]
    run = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)
    evidence = [line for line in run.stdout.splitlines() if line.startswith(("[ok]", "[violation]", "real "))]
    if expected not in run.stdout or (expected == "[ok]") != (run.returncode == 0):
        raise SystemExit(f"{label}: expected {expected}, got exit {run.returncode}\n{run.stdout}")
    if expected == "[violation]" and not re.search(r"state invariant \d+ violated", run.stdout):
        raise SystemExit(f"{label}: expected an invariant violation\n{run.stdout}")
    print(f"{label} (exit {run.returncode}): {' '.join(evidence)}", flush=True)


def check_quint() -> None:
    spec = ROOT / FIXTURE.spec
    source = spec.read_text()
    gate = json.loads((ROOT / "quint-verify/extension_registry.json").read_text())
    verify(spec, gate["full_max_steps"], "unmodified specification", "[ok]")
    with TemporaryDirectory() as temp:
        for mutant in FIXTURE.mutants:
            copy = Path(temp) / spec.name
            copy.write_text(mutant.apply(FIXTURE.spec, source))
            verify(copy, gate["max_steps"], mutant.name, "[violation]")


def forget_cache_entry(variant: str) -> str:
    return (
        "    self.entries.with(|entries| {\n"
        f"      if matches!(entries.get(&key), Some(ExtensionEntry::{variant}(_))) {{\n"
        "        drop(entries.remove(&key));\n"
        "      }\n"
        "    });\n"
        f"{REGISTER}"
    )


def check_property(checkout: Path, label: str, test: str, assertion: str | None = None) -> None:
    test = f"support::extension_property::{test}"
    command = [
        "cargo",
        "test",
        "--locked",
        "-p",
        "fraktor-actor-kernel",
        "--test",
        "extension_registry_mbt_test",
        test,
        "--",
        "--exact",
    ]
    run = subprocess.run(
        command, cwd=checkout, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False
    )
    if assertion is None:
        if run.returncode != 0 or f"test {test} ... ok" not in run.stdout:
            raise SystemExit(f"{label}: the unmodified property must pass\n{run.stdout}")
        status = next(line for line in run.stdout.splitlines() if line.startswith("test result:"))
    else:
        if run.returncode != 101 or f"test {test} ... FAILED" not in run.stdout or assertion not in run.stdout:
            raise SystemExit(f"{label}: expected property failure {assertion!r}, exit {run.returncode}\n{run.stdout}")
        status = next(line for line in run.stdout.splitlines() if assertion in line)
    print(f"{label} (exit {run.returncode}): {status}", flush=True)


def check_rust() -> None:
    mutants = (
        ("duplicate factory", REGISTER, forget_cache_entry("Created"), PROPERTY, "registry factory count:"),
        ("retry failed factory", REGISTER, forget_cache_entry("Failed"), PROPERTY, "registry factory count:"),
        ("duplicate startup", REGISTER, forget_cache_entry("Created"), STARTUP_PROPERTY, "startup attempts:"),
        # Bypass both explicit termination and ActorSystem::drop in the test process.
        (
            "skip startup termination",
            "      system.terminate();\n      return Err(error);",
            "      core::mem::forget(system);\n      return Err(error);",
            STARTUP_PROPERTY,
            "startup termination:",
        ),
    )
    with TemporaryDirectory(prefix="extension-registry-mutants-") as temp:
        checkout = Path(temp)
        subprocess.run(["git", "checkout-index", "--all", f"--prefix={checkout}/"], cwd=ROOT, check=True)
        registry = checkout / REGISTRY
        source = registry.read_text()
        check_property(checkout, "unmodified registration", PROPERTY)
        check_property(checkout, "unmodified startup", STARTUP_PROPERTY)
        for name, before, after, test, assertion in mutants:
            if source.count(before) != 1:
                raise SystemExit(f"{name}: expected one mutation site in {REGISTRY}")
            registry.write_text(source.replace(before, after, 1))
            check_property(checkout, name, test, assertion)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=("quint", "rust"))
    if parser.parse_args().target == "quint":
        check_quint()
    else:
        check_rust()


if __name__ == "__main__":
    main()
