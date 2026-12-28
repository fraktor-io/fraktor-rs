#!/usr/bin/env python3
"""How the ledger's evidence runs reach the lib tests of each crate (#950).

TEST_RUNS is the one table every caller reads. A crate whose lib tests do not
run under its own package has a row: the package or manifest to run, the
features, and the prefix its test names get there. A crate without a row runs
its lib tests under its own package, as `cargo test -p <package> --lib`,
unless its manifest turns them off (`[lib] test = false`); then no run
reaches it and the evidence is rejected.
"""

import tomllib
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class TestRun:
    """One way to run lib tests: the cargo selection and the test name prefix."""

    package: str | None = None
    manifest_path: str | None = None
    no_default_features: bool = False
    features: tuple[str, ...] = ()
    name_prefix: tuple[str, ...] = ()

    def cargo_test(self, *rest: str) -> list[str]:
        """Return the `cargo test --lib` command line, followed by rest."""
        command = ["cargo", "test"]
        if self.package is not None:
            command += ["-p", self.package]
        if self.manifest_path is not None:
            command += ["--manifest-path", self.manifest_path]
        command.append("--lib")
        if self.no_default_features:
            command.append("--no-default-features")
        if self.features:
            command += ["--features", ",".join(self.features)]
        return command + list(rest)

    def full_name(self, module_path: list[str], test: str) -> str:
        """Return the test's name as this run lists it."""
        return "::".join([*self.name_prefix, *module_path, *test.split("::")])


# Keyed by the crate directory, relative to the repository root.
TEST_RUNS = {
    # The kernel crate's own lib tests are off: its unit tests link the test
    # host through tools/kernel-source-tests, whose root holds the kernel's
    # module tree under `kernel_crate`.
    "crates/actor/kernel": TestRun(
        manifest_path="tools/kernel-source-tests/Cargo.toml",
        no_default_features=True,
        features=("test-support", "blocking-api"),
        name_prefix=("kernel_crate",),
    )
}


def crate_test_commands(package: str, crate_dir: str | None) -> list[list[str]]:
    """Return the commands that together run every test of a package.

    `cargo test -p <package>` skips the lib tests of a crate that has a row in
    TEST_RUNS, so the row's own run follows it. crate_dir is relative to the
    repository root.
    """
    commands = [["cargo", "test", "-p", package]]
    run = TEST_RUNS.get(crate_dir) if crate_dir is not None else None
    if run is not None:
        commands.append(run.cargo_test())
    return commands


def test_run_for(repo_root, crate_dir) -> tuple[TestRun | None, str]:
    """Return (the run that reaches the crate's lib tests, why none does)."""
    root = Path(repo_root).resolve()
    crate_dir = Path(crate_dir).resolve()
    key = crate_dir.relative_to(root).as_posix()
    if key in TEST_RUNS:
        return TEST_RUNS[key], ""
    try:
        manifest = tomllib.loads((crate_dir / "Cargo.toml").read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as error:
        return None, f"cannot read {key}/Cargo.toml: {error}"
    package_table = manifest.get("package")
    package = package_table.get("name") if isinstance(package_table, dict) else None
    if not isinstance(package, str):
        return None, f"{key}/Cargo.toml names no package"
    lib_table = manifest.get("lib")
    if isinstance(lib_table, dict) and lib_table.get("test") is False:
        return None, (f"{key} turns its lib tests off and ledger/tools/ledger_test_runs.py has no run for it")
    return TestRun(package=package), ""
