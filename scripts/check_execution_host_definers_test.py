#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_execution_host_definers.py (#999).

The controls copy the repository's crates and break the structure the check
keeps: the bundle without `links`, and a new crate that defines the host
without it. The repository as it is passes."""

from __future__ import annotations

import functools
import os
import shutil
import sys
import tempfile
import textwrap
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_execution_host_definers as check
import execution_host_source
from execution_host_source import SourceFile, definitions_in_package

LINKS_LINE = 'links = "fraktor_actor_execution_host"'


def definitions(source: str, test: bool = False) -> list[tuple[int, bool]]:
    return SourceFile(textwrap.dedent(source), test).definitions


COPIED_PACKAGES = (
    "crates",
    "examples",
    "tools/fraktor-testkit-itf",
    "tools/fraktor-testkit-pbt",
    "tools/fraktor-testkit-stream-kernel-host",
    "tools/kernel-test-host",
    "tools/kernel-source-tests",
)


def parsed_once_per_content(parse: Callable[[str, bool], SourceFile] = SourceFile) -> mock._patch:
    """Reuses the definitions of a file whose text was parsed before.

    The key is the whole text and whether the file's place makes it test code. The check still reads
    every file and decides its place each time, so only the parsing of equal text is saved."""

    @functools.cache
    def remembered(text: str, test: bool) -> SimpleNamespace:
        # The tokens are dropped: those of the whole repository would fill the memory.
        return SimpleNamespace(definitions=tuple(parse(text, test).definitions))

    return mock.patch.object(execution_host_source, "SourceFile", remembered)


class CopiedRepository(unittest.TestCase):
    """A shared copy of the root manifest and the real packages the negative controls mutate."""

    _directory: tempfile.TemporaryDirectory[str]
    _root: Path

    @classmethod
    def setUpClass(cls) -> None:
        cls.enterClassContext(parsed_once_per_content())
        cls._directory = tempfile.TemporaryDirectory()
        cls._root = Path(cls._directory.name)

        def ignore(directory: str, names: list[str]) -> list[str]:
            kept = (".rs", ".toml")
            return [n for n in names if n == "target" or (Path(directory, n).is_file() and not n.endswith(kept))]

        shutil.copy(check.ROOT / "Cargo.toml", cls._root / "Cargo.toml")
        for package in COPIED_PACKAGES:
            shutil.copytree(check.ROOT / package, cls._root / package, ignore=ignore)

    @classmethod
    def tearDownClass(cls) -> None:
        cls._directory.cleanup()

    def setUp(self) -> None:
        self.root = self._root
        self._backups: dict[Path, bytes | None] = {}
        self._created_dirs: list[Path] = []

    def tearDown(self) -> None:
        for path, original in reversed(list(self._backups.items())):
            if original is None:
                path.unlink(missing_ok=True)
            else:
                path.write_bytes(original)
        for directory in reversed(self._created_dirs):
            directory.rmdir()

    def _record_and_prepare(self, path: Path) -> None:
        if path not in self._backups:
            self._backups[path] = path.read_bytes() if path.exists() else None
        missing_parents: list[Path] = []
        current = path.parent
        while current != self.root and not current.exists():
            missing_parents.append(current)
            current = current.parent
        for directory in reversed(missing_parents):
            directory.mkdir()
            self._created_dirs.append(directory)

    def write(self, relative: str, text: str) -> None:
        path = self.root / relative
        self._record_and_prepare(path)
        path.write_text(textwrap.dedent(text), encoding="utf-8")

    def rewrite_raw(self, relative: str, text: str) -> None:
        path = self.root / relative
        self._record_and_prepare(path)
        path.write_text(text, encoding="utf-8")

    def add_workspace_member(self, member: str) -> None:
        manifest = self.root / "Cargo.toml"
        text = manifest.read_text(encoding="utf-8")
        self.assertIn("members = [", text)
        self.rewrite_raw("Cargo.toml", text.replace("members = [\n", f'members = [\n  "{member}",\n', 1))

    def crate_dir(self, package_name: str) -> str:
        for crate in check.load_workspace_crates(self.root):
            if crate.name == package_name:
                return crate.rel_dir
        self.fail(f"workspace crate `{package_name}` not found in {self.root}")

    def test_the_repository_as_it_is_passes(self):
        checked, found = check.violations(check.ROOT)
        self.assertEqual(found, [])
        self.assertGreaterEqual(checked, 7)

    def test_the_copy_passes_before_it_is_broken(self):
        self.assertEqual(check.violations(self.root)[1], [])

    def test_the_bundle_without_links_fails(self):
        bundle_dir = self.crate_dir("fraktor-actor")
        manifest = self.root / f"{bundle_dir}/Cargo.toml"
        text = manifest.read_text(encoding="utf-8")
        self.assertIn(LINKS_LINE, text)
        self.rewrite_raw(f"{bundle_dir}/Cargo.toml", text.replace(LINKS_LINE, ""))
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn(f"{bundle_dir} (fraktor-actor) defines the execution host at src/lib.rs:", found[0])
        self.assertIn("without links", found[0])

    def test_the_test_host_without_links_fails(self):
        manifest = self.root / "tools/kernel-test-host/Cargo.toml"
        self.rewrite_raw(
            "tools/kernel-test-host/Cargo.toml", manifest.read_text(encoding="utf-8").replace(LINKS_LINE, "")
        )
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("tools/kernel-test-host (kernel-test-host)", found[0])

    def test_a_new_crate_that_defines_the_host_without_links_fails(self):
        port_dir = self.crate_dir("fraktor-actor-port")
        extra_dir = "crates/fraktor-actor-adaptor-extra"
        rel_port = Path(os.path.relpath(self.root / port_dir, self.root / extra_dir)).as_posix()
        self.add_workspace_member(extra_dir)
        self.write(
            f"{extra_dir}/Cargo.toml",
            f"""\
            [package]
            name = "fraktor-actor-adaptor-extra"
            version = "0.0.0"
            edition = "2021"

            [dependencies]
            fraktor-actor-port = {{ path = "{rel_port}" }}
            """,
        )
        self.write(
            "crates/fraktor-actor-adaptor-extra/src/lib.rs",
            """\
            mod host;
            """,
        )
        self.write(
            "crates/fraktor-actor-adaptor-extra/src/host.rs",
            """\
            pub struct ExtraHost;
            fraktor_actor_port::define_execution_host!(ExtraHost);
            """,
        )
        found = check.violations(self.root)[1]
        self.assertEqual(
            found,
            [
                "crates/fraktor-actor-adaptor-extra (fraktor-actor-adaptor-extra) defines the execution host at"
                ' src/host.rs:2 without links = "fraktor_actor_execution_host" in its Cargo.toml'
            ],
        )

    def test_a_new_crate_that_exports_the_symbol_by_hand_fails(self):
        self.add_workspace_member("crates/fraktor-actor-hand")
        self.write(
            "crates/fraktor-actor-hand/Cargo.toml",
            '[package]\nname = "fraktor-actor-hand"\nversion = "0.0.0"\nedition = "2021"\n',
        )
        self.write(
            "crates/fraktor-actor-hand/src/lib.rs",
            """\
            #[export_name = "__fraktor_actor_port_context_id_abi_v3_number"]
            fn context_id() {}
            """,
        )
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("src/lib.rs:1", found[0])

    def test_a_port_whose_symbol_follows_the_crate_version_fails(self):
        port_dir = self.crate_dir(check.PORT)
        relative = f"{port_dir}/{check.PORT_SOURCE}"
        current = (self.root / relative).read_text(encoding="utf-8")
        self.assertEqual(current.count("context_id_abi_v5_number"), 2)
        for legacy in ("v0_1_0", "v0_2_0_number"):
            with self.subTest(legacy=legacy):
                self.rewrite_raw(relative, current.replace("context_id_abi_v5_number", f"context_id_{legacy}"))
                name = f"__fraktor_actor_port_context_id_{legacy}"
                expected = f"{relative} (fraktor-actor-port) names {name}, which carries no ABI tag abi_v<number>"
                self.assertEqual(check.violations(self.root)[1], [expected])

    def test_a_test_host_next_to_the_bundle_fails(self):
        testkit_dir = self.crate_dir("fraktor-testkit")
        manifest = self.root / f"{testkit_dir}/Cargo.toml"
        self.write(
            f"{testkit_dir}/tests/own_host.rs",
            """\
            struct OwnHost;
            fraktor_actor_port::define_execution_host!(OwnHost);
            """,
        )
        self.assertIn("fraktor-actor", manifest.read_text(encoding="utf-8"))
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("defines the execution host in a test at tests/own_host.rs:2", found[0])
        self.assertIn("fraktor-actor", found[0])

    def test_a_test_host_next_to_a_bundle_inherited_from_the_workspace_fails(self):
        bundle_dir = self.crate_dir("fraktor-actor")
        root = self.root / "Cargo.toml"
        text = root.read_text(encoding="utf-8")
        if "[workspace.dependencies]\n" not in text:
            self.rewrite_raw(
                "Cargo.toml",
                text.replace(
                    "[workspace]\n",
                    f'[workspace.dependencies]\nfraktor-actor = {{ path = "{bundle_dir}" }}\n\n[workspace]\n',
                    1,
                ),
            )
        self.add_workspace_member("crates/fraktor-actor-inherits")
        self.write(
            "crates/fraktor-actor-inherits/Cargo.toml",
            """\
            [package]
            name = "fraktor-actor-inherits"
            version = "0.0.0"
            edition = "2021"

            [dev-dependencies]
            fraktor-actor = { workspace = true }
            """,
        )
        self.write("crates/fraktor-actor-inherits/src/lib.rs", "")
        self.write(
            "crates/fraktor-actor-inherits/tests/own_host.rs", "fraktor_actor_port::define_execution_host!(OwnHost);\n"
        )
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("fraktor-actor-inherits", found[0])
        self.assertIn("next to fraktor-actor ", found[0])

    def test_two_level_layout_detects_missing_links_and_hidden_crate(self):
        with tempfile.TemporaryDirectory() as tmp:
            two = Path(tmp)
            bundle = two / "crates/actor/bundle"
            (bundle / "src").mkdir(parents=True)
            (two / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["crates/actor/bundle"]\nresolver = "2"\n', encoding="utf-8"
            )
            (bundle / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-actor"\nversion = "0.1.0"\nedition = "2021"\n'
                'links = "fraktor_actor_execution_host"\n',
                encoding="utf-8",
            )
            (bundle / "src/lib.rs").write_text("define_execution_host!(Host);\n", encoding="utf-8")
            (bundle / "build.rs").write_text("fn main() {}\n", encoding="utf-8")
            self.assertEqual(check.violations(two), (1, []))

            # Removing `links` fails with the same violation shape in 2-level layout.
            (bundle / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-actor"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8"
            )
            checked, found = check.violations(two)
            self.assertEqual(checked, 1)
            self.assertEqual(len(found), 1)
            self.assertIn("crates/actor/bundle (fraktor-actor) defines the execution host", found[0])

            # Restoring `links` and adding an unregistered (hidden) crate under crates/ fails and names it.
            (bundle / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-actor"\nversion = "0.1.0"\nedition = "2021"\n'
                'links = "fraktor_actor_execution_host"\n',
                encoding="utf-8",
            )
            hidden = two / "crates/stream/kernel"
            (hidden / "src").mkdir(parents=True)
            (hidden / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-stream-kernel"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8"
            )
            (hidden / "src/lib.rs").write_text("", encoding="utf-8")
            with self.assertRaisesRegex(check.WorkspaceCratesError, "crates/stream/kernel/Cargo.toml"):
                check.violations(two)


class ParsedOncePerContent(unittest.TestCase):
    """The reuse that the class above runs under never answers for other content or another place."""

    HOST = "define_execution_host!(H);\n"
    SAME_LENGTH = "define_execution_h0st!(H);\n"

    def setUp(self) -> None:
        self.parsed: list[tuple[str, bool]] = []

        def parse(text: str, test: bool) -> SourceFile:
            self.parsed.append((text, test))
            return SourceFile(text, test)

        self.enterContext(parsed_once_per_content(parse))
        self.package = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def write(self, relative: str, text: str) -> Path:
        path = self.package / relative
        path.parent.mkdir(exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def test_equal_content_is_parsed_once(self):
        self.write("src/a.rs", self.HOST)
        self.write("src/b.rs", self.HOST)
        for _ in range(2):
            self.assertEqual(definitions_in_package(self.package), (["src/a.rs:1", "src/b.rs:1"], []))
        self.assertEqual(self.parsed, [(self.HOST, False)])

    def test_changed_content_is_parsed_again(self):
        path = self.write("src/lib.rs", self.HOST)
        before = path.stat()
        self.assertEqual(definitions_in_package(self.package), (["src/lib.rs:1"], []))
        # The same path, size and modification time: only the content tells the two apart.
        self.write("src/lib.rs", self.SAME_LENGTH)
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        self.assertEqual(path.stat().st_size, before.st_size)
        self.assertEqual(definitions_in_package(self.package), ([], []))
        self.write("src/lib.rs", "\n" + self.HOST)
        self.assertEqual(definitions_in_package(self.package), (["src/lib.rs:2"], []))
        self.assertEqual([text for text, _ in self.parsed], [self.HOST, self.SAME_LENGTH, "\n" + self.HOST])

    def test_equal_content_in_another_place_is_judged_by_its_place(self):
        self.write("src/lib.rs", self.HOST)
        self.assertEqual(definitions_in_package(self.package), (["src/lib.rs:1"], []))
        self.write("tests/own.rs", self.HOST)
        self.assertEqual(definitions_in_package(self.package), (["src/lib.rs:1"], ["tests/own.rs:1"]))


class AbiTag(unittest.TestCase):
    """The names that the port gives the symbols (#3295)."""

    HOST = "__fraktor_actor_port_execution_host_"
    CONTEXT = "__fraktor_actor_port_context_id_"

    def source(self, host: str, context: str, defined_host: str) -> str:
        return f"""\
        extern "Rust" {{
          // #[link_name = "{self.HOST}v0_1_0"]
          #[link_name = "{self.HOST}{host}"]
          fn host();
          #[link_name = "{self.CONTEXT}{context}"]
          fn context() -> usize;
        }}
        macro_rules! define_execution_host {{
          () => {{
            #[export_name = "{self.HOST}{defined_host}"]
            fn host() {{}}
            #[export_name = "{self.CONTEXT}{context}"]
            fn context() -> usize {{ 0 }}
          }};
        }}
        """

    def test_one_tag_for_every_name_passes(self):
        for host in ("abi_v3_stack_trace", "abi_v3"):
            with self.subTest(host=host):
                self.assertEqual(check.abi_tag_violations(self.source(host, "abi_v3_number", host)), [])

    def test_a_name_with_a_crate_version_fails(self):
        for host in ("v0_0_0", "v0_1_0", "v0_2_0", "v0_2_0_stack_trace", "abi_v0_2_0"):
            with self.subTest(host=host):
                self.assertEqual(
                    check.abi_tag_violations(self.source(host, "abi_v3_number", host)),
                    [f"names {self.HOST}{host}, which carries no ABI tag abi_v<number>"],
                )

    def test_a_definition_under_another_tag_than_the_declaration_fails(self):
        found = check.abi_tag_violations(self.source("abi_v3", "abi_v3_number", "abi_v4"))
        self.assertEqual(
            found,
            [
                f"declares ['{self.HOST}abi_v3'] and defines ['{self.HOST}abi_v4'], not one name for {self.HOST}*",
                "gives the symbols different ABI tags: abi_v3, abi_v4",
            ],
        )

    def test_two_symbols_under_different_tags_fail(self):
        found = check.abi_tag_violations(self.source("abi_v4", "abi_v3_number", "abi_v4"))
        self.assertEqual(found, ["gives the symbols different ABI tags: abi_v3, abi_v4"])

    def test_a_source_without_the_symbols_fails(self):
        found = check.abi_tag_violations("fn host() {}\n")
        self.assertEqual([line.split(",")[0] for line in found], ["declares [] and defines []"] * 2)


class Sources(unittest.TestCase):
    def test_the_invocation_of_the_macro_is_a_definition(self):
        self.assertEqual(definitions("x::define_execution_host!(H);\n"), [(1, False)])

    def test_the_body_of_macro_rules_is_not(self):
        source = """\
        macro_rules! define_execution_host {
          ($h:expr) => {
            #[export_name = "__fraktor_actor_port_execution_host_abi_v3"]
            fn f() {}
            $crate::define_execution_host!(@provider $h, {});
          };
        }
        """
        self.assertEqual(definitions(source), [])

    def test_a_declaration_in_an_extern_block_is_not(self):
        source = """\
        extern "Rust" {
          #[link_name = "__fraktor_actor_port_execution_host_abi_v3"]
          fn linked();
          fn __fraktor_actor_port_execution_host_abi_v3();
          fn __fraktor_actor_port_context_id_abi_v3_number() -> Marker<{ 1 }>;
        }
        """
        self.assertEqual(definitions(source), [])

    def test_comments_and_strings_are_not(self):
        source = """\
        // define_execution_host!(H);
        /* define_execution_host!(H); /* nested */ */
        const A: &str = "define_execution_host!(H)";
        const B: &str = r#"define_execution_host!(H)"#;
        """
        self.assertEqual(definitions(source), [])

    def test_a_function_named_after_the_symbol_with_a_body_is(self):
        source = "#[no_mangle]\nfn __fraktor_actor_port_execution_host_abi_v3() -> (u8, u8) { (0, 0) }\n"
        self.assertEqual(definitions(source), [(2, False)])

    def test_the_context_id_symbol_is_a_definition(self):
        source = (
            '#[export_name = "__fraktor_actor_port_context_id_abi_v3_number"]\n'
            "fn context_id() -> usize { usize::MAX }\n"
        )
        self.assertEqual(definitions(source), [(1, False)])

    def test_a_name_from_before_the_abi_tag_is_a_definition(self):
        for name in ("execution_host_v0_1_0", "execution_host_v0_2_0_stack_trace", "context_id_v0_2_0"):
            with self.subTest(name=name):
                source = f'#[export_name = "__fraktor_actor_port_{name}"]\nfn host() {{}}\n'
                self.assertEqual(definitions(source), [(1, False)])

    def test_a_raw_string_export_name_is_a_definition(self):
        source = '#[export_name = r#"__fraktor_actor_port_execution_host_abi_v3"#]\nfn host() {}\n'
        self.assertEqual(definitions(source), [(1, False)])

    def test_an_escaped_export_name_is_a_definition(self):
        for literal in (
            r'"\x5f_fraktor_actor_port_execution_host_abi_v3"',
            r'"\u{5_f}_fraktor_actor_port_execution_host_abi_v3"',
            '"_\\\n    _fraktor_actor_port_execution_host_abi_v3"',
        ):
            with self.subTest(literal=literal):
                self.assertEqual(definitions(f"#[export_name = {literal}]\nfn host() {{}}\n"), [(1, False)])

    def test_export_name_does_not_decode_raw_strings_or_escaped_backslashes(self):
        for literal in (
            r'r#"\x5f_fraktor_actor_port_execution_host_abi_v3"#',
            r'"\\x5f_fraktor_actor_port_execution_host_abi_v3"',
        ):
            with self.subTest(literal=literal):
                self.assertEqual(definitions(f"#[export_name = {literal}]\nfn host() {{}}\n"), [])

    def test_cfg_test_after_export_name_makes_it_test_code(self):
        source = '#[export_name = "__fraktor_actor_port_execution_host_abi_v3"]\n#[cfg(test)]\nfn host() {}\n'
        self.assertEqual(definitions(source), [(1, True)])

    def test_cfg_test_items_and_modules_are_test_code(self):
        source = """\
        #[cfg(test)]
        define_execution_host!(A);
        #[cfg(all(test, feature = "x"))]
        mod inline {
          define_execution_host!(B);
        }
        #[cfg(not(test))]
        define_execution_host!(C);
        #[cfg(any(test, feature = "x"))]
        define_execution_host!(D);
        """
        self.assertEqual(definitions(source), [(2, True), (5, True), (8, False), (10, False)])

    def test_an_inner_cfg_test_makes_the_file_test_code(self):
        self.assertEqual(definitions("#![cfg(test)]\ndefine_execution_host!(A);\n"), [(2, True)])

    def test_cfg_test_inside_a_function_body_makes_the_item_test_code(self):
        source = """\
        fn outer() {
          #[cfg(test)]
          #[export_name = "__fraktor_actor_port_execution_host_abi_v3"]
          fn host() {}
          define_execution_host!(Product);
        }
        """
        self.assertEqual(definitions(source), [(3, True), (5, False)])

    def test_cfg_test_applies_to_the_body_after_braces_in_the_signature(self):
        for signature in (
            "fn outer() -> Marker<{ 1 }>",
            "fn 東京() -> Marker<{ 1 }>",
            "fn\u200er#℘() -> Marker<{ 1 }>",
            "pub(crate) fn outer<F: Fn() -> Marker<{ 1 }>>()",
            "fn outer<T>() where T: Bound<Marker<{ 1 }>>",
            "fn outer() -> ty!{}",
            "fn outer() -> ty!()",
            "fn outer() -> !",
        ):
            with self.subTest(signature=signature):
                source = f"""\
                #[cfg(test)]
                {signature} {{
                  #[export_name = "__fraktor_actor_port_execution_host_abi_v3"]
                  fn host() {{}}
                }}
                define_execution_host!(Product);
                """
                self.assertEqual(definitions(source), [(3, True), (6, False)])

    def test_a_file_no_target_compiles_still_counts(self):
        found = self.package_definitions({"src/lib.rs": "", "src/unused.rs": "define_execution_host!(Unused);\n"})
        self.assertEqual(found, (["src/unused.rs:1"], []))

    def test_a_cfg_test_mod_in_another_file_does_not_make_the_file_test_code(self):
        found = self.package_definitions(
            {
                "src/lib.rs": '#[cfg(test)]\n#[path = "lib_test.rs"]\nmod tests;\n',
                "src/lib_test.rs": "define_execution_host!(Test);\n",
                "tests/own.rs": "define_execution_host!(Own);\n",
                "benches/own.rs": "#[cfg(not(test))]\ndefine_execution_host!(Bench);\n",
            }
        )
        self.assertEqual(found, (["src/lib_test.rs:1"], ["benches/own.rs:2", "tests/own.rs:1"]))

    def test_target_and_nested_packages_are_not_read(self):
        found = self.package_definitions(
            {
                "src/lib.rs": "",
                "target/debug/build/out/gen.rs": "define_execution_host!(Generated);\n",
                "fuzz/Cargo.toml": '[package]\nname = "fuzz"\n',
                "fuzz/src/lib.rs": "define_execution_host!(Fuzz);\n",
            }
        )
        self.assertEqual(found, ([], []))

    def package_definitions(self, files: dict[str, str]) -> tuple[list[str], list[str]]:
        with tempfile.TemporaryDirectory() as directory:
            for relative, text in files.items():
                path = Path(directory, relative)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(textwrap.dedent(text), encoding="utf-8")
            return definitions_in_package(Path(directory))


if __name__ == "__main__":
    unittest.main()
