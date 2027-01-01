#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check PATH_RULES of select_pr_ci_jobs.py against the manifests of the tools that the heavy jobs build.

Each heavy job builds tools outside the workspace. A job may be skipped for a crate only if none of its
tools reaches that crate, so these tests read what each tool depends on from the `Cargo.toml` files.
Every change of a `Cargo.toml` selects the python gate and with it this test.
"""

from __future__ import annotations

import sys
import tempfile
import tomllib
import unittest
from collections.abc import Iterator
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import crate_paths  # noqa: E402
import select_pr_ci_jobs as mod  # noqa: E402

DEPENDENCY_KINDS = ("dependencies", "build-dependencies", "dev-dependencies")
SKIPPED_FAMILIES = ("persistence", "remote", "cluster")
# no-std-reentry builds it too. PATH_RULES has no row for it, so that a change of it runs every heavy job.
TOOL_WITHOUT_A_ROW = "tools/wasm-browser-prototype"


def tools_of_heavy_jobs() -> dict[str, frozenset[str]]:
    """The directories under tools/ that PATH_RULES gives to heavy jobs."""
    return {
        pattern.removesuffix("/*"): jobs
        for patterns, jobs in mod.PATH_RULES
        for pattern in patterns
        if jobs and pattern.startswith("tools/")
    }


def read_manifest(directory: Path) -> dict:
    return tomllib.loads((directory / "Cargo.toml").read_text(encoding="utf-8"))


def dependencies(manifest: dict, kinds: tuple[str, ...]) -> Iterator[tuple[str, object]]:
    """Every dependency of these kinds, for every target, and every patch of a registry."""
    for table in (manifest, *manifest.get("target", {}).values()):
        for kind in kinds:
            yield from table.get(kind, {}).items()
    for patched in manifest.get("patch", {}).values():
        yield from patched.items()


def resolve(directory: Path, name: str, spec: object) -> Path | None:
    """The directory of a dependency, None for one of a registry, or an error for any other form."""
    table = {"version": spec} if isinstance(spec, str) else spec
    if not isinstance(table, dict):
        raise ValueError(f"{directory}: unknown form of the dependency {name}")
    if table.get("workspace") is True:
        candidates = (directory, *directory.parents)
        roots = (root for root in candidates if (root / "Cargo.toml").is_file() and "workspace" in read_manifest(root))
        root = next(roots, None)
        inherited = {} if root is None else read_manifest(root)["workspace"].get("dependencies", {})
        if root is None or name not in inherited:
            raise ValueError(f"{directory}: no workspace declares the dependency {name}")
        return resolve(root, name, inherited[name])
    if "path" in table:
        return (directory / table["path"]).resolve()
    if "git" in table or "version" not in table or str(table.get("package", name)).startswith("fraktor"):
        raise ValueError(f"{directory}: cannot tell which directory holds the dependency {name}")
    return None


def closure(root: Path, tool: str, *, dev_of_crates: bool) -> set[str]:
    """The directories that the packages under `tool` reach, themselves included.

    Cargo builds the dev-dependencies of the tool alone. With `dev_of_crates` those of the crates
    that it reaches count too.
    """
    root = root.resolve()
    own = {path.parent for path in (root / tool).rglob("Cargo.toml") if "target" not in path.relative_to(root).parts}
    if not own:
        raise ValueError(f"{tool} has no Cargo.toml")
    reached: set[Path] = set()
    waiting = list(own)
    while waiting:
        directory = waiting.pop()
        if directory in reached:
            continue
        reached.add(directory)
        kinds = DEPENDENCY_KINDS if dev_of_crates or directory in own else DEPENDENCY_KINDS[:2]
        found = (resolve(directory, name, spec) for name, spec in dependencies(read_manifest(directory), kinds))
        waiting.extend(path for path in found if path is not None)
    for link in (root / tool).rglob("*"):
        if link.is_symlink() and "target" not in link.relative_to(root).parts:
            reached.add(next(path for path in link.resolve().parents if (path / "Cargo.toml").is_file()))
    return {path.relative_to(root).as_posix() for path in reached}


def skipped_crates(root: Path) -> list[str]:
    manifests = (path for family in SKIPPED_FAMILIES for path in (root / "crates").glob(f"{family}*/*/Cargo.toml"))
    return sorted(path.parent.relative_to(root).as_posix() for path in manifests)


class StandaloneToolClosureTests(unittest.TestCase):
    def test_a_crate_that_a_tool_builds_selects_the_jobs_of_the_tool(self) -> None:
        tools = tools_of_heavy_jobs()
        self.assertEqual(frozenset().union(*tools.values()), mod.ALL_JOBS, "a heavy job has no tool in PATH_RULES")
        for tool, jobs in tools.items():
            reached = closure(mod.ROOT, tool, dev_of_crates=False)
            self.assertTrue(any(path.startswith("crates/actor/") for path in reached), (tool, reached))
            for directory in reached:
                for file in ("src/lib.rs", "Cargo.toml"):
                    with self.subTest(tool=tool, path=f"{directory}/{file}"):
                        selected = mod.select_pr_ci_jobs("pull_request", [f"{directory}/{file}"])
                        self.assertEqual({job for job in jobs if not selected[job]}, set())

    def test_no_tool_reaches_a_skipped_family(self) -> None:
        crates = skipped_crates(mod.ROOT)
        for family in SKIPPED_FAMILIES:
            self.assertTrue(any(path.startswith(f"crates/{family}") for path in crates), family)
        for tool in (*tools_of_heavy_jobs(), TOOL_WITHOUT_A_ROW):
            with self.subTest(tool=tool):
                self.assertEqual(closure(mod.ROOT, tool, dev_of_crates=True) & set(crates), set())

    def test_every_crate_of_a_skipped_family_selects_no_heavy_job(self) -> None:
        # A new crate of these families runs every heavy job until INDEPENDENT_CRATES names it.
        for directory in skipped_crates(mod.ROOT):
            for file in ("src/lib.rs", "tests/a_test.rs", "specs/interface/a_contract.qnt", "Cargo.toml"):
                with self.subTest(path=f"{directory}/{file}"):
                    selected = mod.select_pr_ci_jobs("pull_request", [f"{directory}/{file}"])
                    self.assertEqual([job for job, runs in selected.items() if runs], [], "name it in select_pr_ci_jobs_crates.py")

    def test_path_rules_name_only_crates_of_the_workspace(self) -> None:
        packages, error = crate_paths.load_workspace_crates(mod.read_repo_file(mod.ROOT))
        self.assertIsNone(error)
        named = {
            pattern.split("/")[1]
            for patterns, _ in mod.PATH_RULES
            for pattern in patterns
            if pattern.startswith(tuple(f"crates/fraktor-{family}" for family in SKIPPED_FAMILIES))
        }
        self.assertEqual(named - set((packages or {}).values()), set())


class ClosureReaderTests(unittest.TestCase):
    """The reader finds a dependency in each form that Cargo knows, and refuses a form it cannot follow."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.write("Cargo.toml", '[workspace]\n[workspace.dependencies]\nheld = { path = "crates/persistence/kernel" }\n')
        self.write("crates/persistence/kernel/Cargo.toml", '[package]\nname = "held"\n')
        self.write("crates/actor/kernel/Cargo.toml", '[package]\nname = "actor"\n')

    def write(self, path: str, text: str) -> None:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def tool(self, text: str) -> set[str]:
        self.write("tools/check/Cargo.toml", text)
        return closure(self.root, "tools/check", dev_of_crates=False)

    def test_every_form_of_a_path_dependency_is_followed(self) -> None:
        held = '{ path = "../../crates/persistence/kernel" }'
        for text in (
            f"[workspace]\n[dependencies]\nheld = {held}\n",
            f"[dev-dependencies]\nheld = {held}\n",
            f"[build-dependencies]\nheld = {held}\n",
            '[dependencies]\nheld = { path = "../../crates/persistence/kernel", optional = true }\n',
            '[dependencies]\nother = { package = "held", path = "../../crates/persistence/kernel" }\n',
            f"[target.'cfg(unix)'.dependencies]\nheld = {held}\n",
            f"[patch.crates-io]\nheld = {held}\n",
            "[dependencies]\nheld = { workspace = true }\n",
            "[dependencies]\nheld.workspace = true\n",
        ):
            with self.subTest(text=text):
                self.assertIn("crates/persistence/kernel", self.tool(text))

    def test_a_crate_reached_through_another_one_is_found(self) -> None:
        actor = '[package]\nname = "actor"\n'
        uses_actor = '[dependencies]\nactor = { path = "../../crates/actor/kernel" }\n'
        for kind, built in (("dependencies", True), ("build-dependencies", True), ("dev-dependencies", False)):
            with self.subTest(kind=kind):
                self.write("crates/actor/kernel/Cargo.toml", f"{actor}[{kind}]\nheld.workspace = true\n")
                self.assertEqual("crates/persistence/kernel" in self.tool(uses_actor), built)
                every = closure(self.root, "tools/check", dev_of_crates=True)
                self.assertIn("crates/persistence/kernel", every)

    def test_a_package_below_the_tool_and_a_link_count(self) -> None:
        self.write("tools/check/user/Cargo.toml", '[dependencies]\nheld = { path = "../../../crates/persistence/kernel" }\n')
        self.assertIn("crates/persistence/kernel", self.tool("[workspace]\n"))
        self.write("crates/remote/kernel/Cargo.toml", '[package]\nname = "remote"\n')
        self.write("crates/remote/kernel/src/lib.rs", "")
        (self.root / "tools/check/linked").symlink_to("../../crates/remote/kernel/src")
        self.assertIn("crates/remote/kernel", self.tool("[workspace]\n"))

    def test_a_form_that_hides_the_directory_is_an_error(self) -> None:
        for text in (
            '[dependencies]\nfraktor-remote = "0.1"\n',
            '[dependencies]\nheld = { version = "0.1", package = "fraktor-remote" }\n',
            '[dependencies]\nheld = { git = "https://example.com/held" }\n',
            "[dependencies]\nheld = {}\n",
            "[dependencies]\nheld = 1\n",
            "[dependencies]\nunknown.workspace = true\n",
        ):
            with self.subTest(text=text), self.assertRaises(ValueError):
                self.tool(text)
        with self.assertRaises(ValueError):
            closure(self.root, "tools/absent", dev_of_crates=False)


if __name__ == "__main__":
    unittest.main()
