#!/usr/bin/env python3
"""Run one ledger test file through the Cargo test target that compiles it (#334).

A crate with `autotests = false` may compile `tests/<stem>.rs` as `mod <stem>;`
of a consolidated harness such as `tests/integration.rs` instead of as its own
`[[test]]` target. `resolve` finds that harness from the crate manifest, and
`run_test_file` runs `--test <harness> <stem>::`. The filter is a substring
match, so `scope_output` keeps only the module's results, strips the module
prefix, and replaces every summary with one recounted summary. Callers then
read the output as if the file were its own binary. A file in no target keeps
its stem, so Cargo reports `no test target named`.

A file under a crate's `src/` is a module of the crate's lib tests. `resolve`
takes the run that reaches them from `ledger_test_runs`: the kernel crate's
run through `tools/kernel-source-tests`. Like Cargo, it reads paths from the
repository root, which is the current directory.
"""

import re
import subprocess
import tomllib
from dataclasses import dataclass
from pathlib import Path

from ledger_rust_source import build_module_map
from ledger_test_runs import TestRun, test_run_for

ROOT_MODULE = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;", re.MULTILINE)
RESULT_LINE = re.compile(r"^test (\S+)((?: - should panic)? \.\.\. (ok|ignored|FAILED)\b.*)$")
SUMMARY = re.compile(r"^test result: (?:ok|FAILED)\. \d+ passed; \d+ failed; \d+ ignored;")


@dataclass(frozen=True)
class CargoTarget:
    """The test binary that compiles a test file, and the file's module inside it.

    `lib_run` is set for a file of the lib tests; otherwise `binary` names a `--test` target.
    """

    binary: str
    module: str | None = None
    lib_run: TestRun | None = None

    def command(self, crate: str) -> list[str]:
        module_filter = [f"{self.module}::"] if self.module else []
        if self.lib_run is not None:
            return self.lib_run.cargo_test(*module_filter)
        return ["cargo", "test", "-p", crate, "--test", self.binary, *module_filter]


def resolve(test_file: str | Path) -> CargoTarget:
    path = Path(test_file).resolve()
    own_binary = CargoTarget(path.stem)
    crate_dir = next((parent for parent in path.parents if (parent / "Cargo.toml").is_file()), None)
    if crate_dir is None:
        return own_binary
    if crate_dir / "src" in path.parents:
        return _resolve_lib_module(crate_dir, path) or own_binary
    try:
        manifest = tomllib.loads((crate_dir / "Cargo.toml").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return own_binary
    targets = [
        (entry["name"], (crate_dir / entry.get("path", f"tests/{entry['name']}.rs")).resolve())
        for entry in manifest.get("test", [])
        if isinstance(entry, dict) and isinstance(entry.get("name"), str)
    ]
    for name, source in targets:
        if source == path:
            return CargoTarget(name)
    package = manifest.get("package")
    autotests = package.get("autotests", True) if isinstance(package, dict) else True
    if autotests and path.parent == crate_dir / "tests":
        return own_binary
    for name, source in targets:
        if source.parent == path.parent and path.stem in _root_modules(source):
            return CargoTarget(name, path.stem)
    return own_binary


def _resolve_lib_module(crate_dir: Path, path: Path) -> CargoTarget | None:
    """The lib test run and full module path of a source file, or None when no single one reaches it."""
    root = Path.cwd().resolve()
    if root not in crate_dir.parents:
        return None
    run, _reason = test_run_for(root, crate_dir)
    module_paths = build_module_map(crate_dir / "src").get(str(path), [])
    if run is None or len(module_paths) != 1 or not module_paths[0]:
        return None
    module_path = module_paths[0]
    return CargoTarget(path.stem, run.full_name(module_path[:-1], module_path[-1]), run)


def _root_modules(source: Path) -> set[str]:
    try:
        return set(ROOT_MODULE.findall(source.read_text(encoding="utf-8")))
    except (OSError, UnicodeDecodeError):
        return set()


def scope_output(returncode: int, output: str, module: str | None) -> tuple[int, str]:
    """Narrow a harness run to one module, as if that module were its own binary."""
    if module is None:
        return returncode, output
    prefix = f"{module}::"
    counts = {"ok": 0, "FAILED": 0, "ignored": 0}
    lines = []
    summary_at = None
    for line in output.split("\n"):
        result = RESULT_LINE.match(line)
        if SUMMARY.match(line):
            if summary_at is None:
                summary_at = len(lines)
                lines.append(line)
        elif result is None:
            lines.append(line)
        elif result.group(1).startswith(prefix):
            counts[result.group(3)] += 1
            lines.append(f"test {result.group(1).removeprefix(prefix)}{result.group(2)}")
    if summary_at is None:
        return returncode, output
    status = "FAILED" if counts["FAILED"] else "ok"
    summary = f"test result: {status}. {counts['ok']} passed; {counts['FAILED']} failed; {counts['ignored']} ignored;"
    lines[summary_at] = SUMMARY.sub(summary, lines[summary_at])
    return (101 if counts["FAILED"] else 0), "\n".join(lines)


def run_test_file(crate: str, test_file: str, timeout: int = 540) -> tuple[int, str]:
    """Run one test file's tests; return the scoped exit code and stdout plus stderr."""
    target = resolve(test_file)
    proc = subprocess.run(target.command(crate), check=False, capture_output=True, text=True, timeout=timeout)
    return scope_output(proc.returncode, proc.stdout + proc.stderr, target.module)
