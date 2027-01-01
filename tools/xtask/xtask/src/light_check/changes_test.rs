// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeSet, fs, path::Path, process::Command};

use tempfile::{tempdir, TempDir};

use super::{ci_skips_fast_gates, docs_only, Changes, Tests};
use crate::scope_select::changed_paths;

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
  Changes::read(root.path(), &paths, false).unwrap()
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
fn a_library_without_tests_of_its_own_selects_none() {
  let root = repository();
  for (name, kernel) in [("fraktor-actor-kernel", true), ("other-kernel", false)] {
    write(root.path(), "crates/other/Cargo.toml", &format!("{}[lib]\ntest = false\n", package(name, "")));
    let changes = Changes::read(root.path(), &["crates/other/src/lib.rs".to_owned()].into(), false).unwrap();
    assert!(changes.packages[0].tests.is_empty());
    assert_eq!(changes.kernel_source, kernel, "{name}");
  }
}

#[test]
fn a_test_file_selects_its_target_and_a_shared_file_is_reported() {
  let changes = read(&["crates/base/tests/one.rs", "crates/base/tests/group/part.rs", "crates/base/tests/common.txt"]);
  assert_eq!(changes.packages[0].tests, targets(&["group", "one"]));
  assert_eq!(changes.unresolved, ["crates/base/tests/common.txt"]);
}

#[test]
fn a_test_file_brings_the_features_its_target_requires() {
  let root = repository();
  let gated = "[features]\na = []\nb = []\n[[test]]\nname = \"gated\"\nrequired-features = [\"a\", \"b\"]\n";
  write(root.path(), "crates/other/Cargo.toml", &format!("{}{gated}", package("other", "")));
  write(root.path(), "crates/other/tests/gated.rs", "");
  write(root.path(), "crates/other/tests/open.rs", "");
  for (file, features) in [("gated", &["a", "b"][..]), ("open", &[])] {
    let paths = [format!("crates/other/tests/{file}.rs")].into();
    let changes = Changes::read(root.path(), &paths, false).unwrap();
    let features = features.iter().map(|name| (*name).to_owned()).collect();
    assert_eq!(changes.packages[0].tests, Tests { features, ..targets(&[file]) });
  }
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
  assert!(!changes.product);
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
fn the_files_that_decide_the_formatting_are_noticed() {
  for (path, formatting) in [
    ("rustfmt.toml", true),
    (".rustfmt.toml", true),
    ("crates/rustfmt.toml", true),
    ("tools/xtask/rustfmt.toml", true),
    ("rust-toolchain.toml", true),
    ("rust-toolchain", true),
    ("Cargo.toml", true),
    ("Cargo.lock", false),
    ("crates/base/src/lib.rs", false),
  ] {
    assert_eq!(read(&[path]).formatting, formatting, "{path}");
  }
}

#[test]
fn the_selector_of_ci_decides_what_is_documentation_only() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  for (paths, expected) in [
    (&["website/scripts/check.py", "tools/doc-semantic-verify/verify.py"][..], true),
    (&["docs/verification/mbt-fixture-exceptions.md"], true),
    (&["ledger/nodes.yaml", "README.md"], true),
    (&["ledger/nodes.yaml", "ledger/tools/pekko_baseline.py"], false),
    (&["ledger/other.yaml"], false),
    (&["README.md", "Cargo.lock"], false),
    (&["scripts/check_pr.sh"], false),
  ] {
    let paths = paths.iter().map(|path| (*path).to_owned()).collect();
    assert_eq!(docs_only(&root, &paths), Ok(expected), "{paths:?}");
  }
}

fn git(root: &Path, args: &[&str]) {
  let identity = ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"];
  let output = Command::new("git").current_dir(root).args(identity).args(args).output().unwrap();
  assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
}

#[test]
fn a_local_file_does_not_hide_that_the_commits_are_documentation() {
  let scripts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../scripts");
  for (committed, local, skips) in [
    (Some("README.md"), Some("notes.txt"), true),
    (Some("README.md"), None, true),
    (Some("notes.txt"), Some("README.md"), false),
    (None, Some("README.md"), true),
    (None, Some("notes.txt"), false),
  ] {
    let root = tempdir().unwrap();
    let r = root.path();
    for name in ["select_pr_ci_jobs.py", "select_pr_ci_jobs_crates.py", "crate_paths.py"] {
      write(r, &format!("scripts/{name}"), &fs::read_to_string(scripts.join(name)).unwrap());
    }
    write(r, ".gitignore", "__pycache__/\n");
    git(r, &["init", "-q", "-b", "main"]);
    git(r, &["add", "."]);
    git(r, &["commit", "-q", "-m", "base"]);
    git(r, &["switch", "-q", "-c", "topic"]);
    if let Some(path) = committed {
      write(r, path, "");
      git(r, &["add", "."]);
      git(r, &["commit", "-q", "-m", "change"]);
    }
    if let Some(path) = local {
      write(r, path, "");
    }
    let paths = changed_paths(r).unwrap().into_iter().collect();
    let whole = docs_only(r, &paths).unwrap();
    assert_eq!(ci_skips_fast_gates(r, whole), Ok(skips), "commit {committed:?}, local {local:?}");
  }
}

#[test]
fn a_selector_that_fails_stops_the_run() {
  let error = docs_only(repository().path(), &["README.md".to_owned()].into()).unwrap_err();
  assert!(error.starts_with("scripts/select_pr_ci_jobs.py: "), "{error}");
}
