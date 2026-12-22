// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeSet, fs, path::Path};

use tempfile::{tempdir, TempDir};

use super::{Changes, Tests};

fn write(root: &Path, path: &str, text: &str) {
  let path = root.join(path);
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, text).unwrap();
}

fn package(name: &str, dependencies: &str) -> String {
  format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2021\"\n[dependencies]\n{dependencies}")
}

/// A workspace whose `fraktor-stream-kernel` depends on `base`, and a tool outside it.
fn repository() -> TempDir {
  let root = tempdir().unwrap();
  let r = root.path();
  write(r, "Cargo.toml", "[workspace]\nmembers = [\"crates/*\"]\nresolver = \"2\"\n");
  write(r, "crates/base/Cargo.toml", &package("base", ""));
  write(r, "crates/base/src/lib.rs", "");
  write(r, "crates/base/tests/one.rs", "");
  write(r, "crates/base/tests/group/main.rs", "mod part;");
  write(r, "crates/base/tests/group/part.rs", "");
  write(r, "crates/base/tests/common.txt", "");
  write(r, "crates/other/Cargo.toml", &package("other", ""));
  write(r, "crates/other/src/lib.rs", "");
  write(r, "crates/stream/Cargo.toml", &package("fraktor-stream-kernel", "base = { path = \"../base\" }\n"));
  write(r, "crates/stream/src/lib.rs", "");
  write(r, "tools/t/Cargo.toml", &format!("[workspace]\n{}", package("t", "")));
  write(r, "tools/t/src/main.rs", "fn main() {}");
  write(r, "mbt-replays/one.json", r#"{"spec": "crates/other/specs/s.qnt", "source": "crates/base/tests/one.rs"}"#);
  root
}

fn read(paths: &[&str]) -> Changes {
  let root = repository();
  let paths: BTreeSet<_> = paths.iter().map(|path| (*path).to_owned()).collect();
  Changes::read(root.path(), &paths).unwrap()
}

fn targets(names: &[&str]) -> Tests {
  Tests { targets: names.iter().map(|name| (*name).to_owned()).collect(), ..Tests::default() }
}

#[test]
fn a_source_selects_the_unit_tests_of_its_package_alone() {
  let changes = read(&["crates/base/src/lib.rs"]);
  assert_eq!(changes.packages.len(), 1);
  assert_eq!(changes.packages[0].name, "base");
  assert_eq!(changes.packages[0].workspace, "");
  assert_eq!(changes.packages[0].tests, Tests { lib: true, ..Tests::default() });
}

#[test]
fn a_test_file_selects_its_target_and_a_shared_file_is_reported() {
  let changes = read(&["crates/base/tests/one.rs", "crates/base/tests/group/part.rs", "crates/base/tests/common.txt"]);
  assert_eq!(changes.packages[0].tests, targets(&["group", "one"]));
  assert_eq!(changes.unresolved, ["crates/base/tests/common.txt"]);
}

#[test]
fn a_spec_selects_the_test_that_replays_it() {
  let changes = read(&["crates/other/specs/s.qnt"]);
  let base = changes.packages.iter().find(|package| package.name == "base").unwrap();
  assert_eq!(base.tests, targets(&["one"]));
}

#[test]
fn a_tool_is_checked_in_its_own_workspace() {
  let changes = read(&["tools/t/src/main.rs"]);
  assert_eq!(changes.packages[0].workspace, "tools/t");
  assert_eq!(changes.packages[0].tests, Tests { bins: true, ..Tests::default() });
  assert!(!changes.product && !changes.docs_only);
}

#[test]
fn the_stream_kernel_is_touched_through_its_dependencies_and_root_manifests() {
  for (path, touched) in [
    ("crates/base/src/lib.rs", true),
    ("crates/stream/src/lib.rs", true),
    ("Cargo.lock", true),
    ("crates/other/src/lib.rs", false),
    ("tools/t/src/main.rs", false),
  ] {
    assert_eq!(read(&[path]).stream_kernel, touched, "{path}");
  }
}

#[test]
fn only_documentation_paths_make_a_documentation_change() {
  assert!(read(&["README.md"]).docs_only);
  assert!(!read(&["README.md", "Cargo.lock"]).docs_only);
}
