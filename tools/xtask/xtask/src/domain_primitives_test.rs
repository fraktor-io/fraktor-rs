// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, fs};

use tempfile::tempdir;

use super::*;

#[test]
fn matches_flat_and_two_level_crates_and_rejects_wrong_crate_name() {
  let dir = tempdir().unwrap();
  let flat_rel = "crates/fraktor-actor-domain/src/executor/decision.rs";
  let grouped_rel = "crates/actor/domain/src/executor/decision.rs";
  for rel in [flat_rel, grouped_rel] {
    let full = dir.path().join(rel);
    fs::create_dir_all(full.parent().unwrap()).unwrap();
    fs::write(&full, "pub struct Decision;\n").unwrap();
  }

  let flat_crates =
    BTreeMap::from([("crates/fraktor-actor-domain".to_owned(), "fraktor-actor-domain".to_owned())]);
  let grouped_crates =
    BTreeMap::from([("crates/actor/domain".to_owned(), "fraktor-actor-domain".to_owned())]);

  assert!(
    rust_declares_type(dir.path(), flat_rel, "fraktor_actor_domain::executor::Decision", &flat_crates).unwrap()
  );
  assert!(rust_declares_type(
    dir.path(),
    grouped_rel,
    "fraktor_actor_domain::executor::Decision",
    &grouped_crates
  )
  .unwrap());
  // Directory leaf `domain` must not pass when the crate package name is `fraktor-actor-domain`.
  assert!(!rust_declares_type(dir.path(), grouped_rel, "domain::executor::Decision", &grouped_crates).unwrap());
}

#[test]
fn resolves_tools_crate_from_nearest_cargo_toml_and_errors_when_unresolvable() {
  let dir = tempdir().unwrap();
  let tool_manifest = dir.path().join("tools/my-tool/Cargo.toml");
  fs::create_dir_all(tool_manifest.parent().unwrap()).unwrap();
  fs::write(&tool_manifest, "[package]\nname = \"my-tool-pkg\"\nversion = \"0.1.0\"\n").unwrap();
  let tool_file = "tools/my-tool/src/rule.rs";
  fs::create_dir_all(dir.path().join("tools/my-tool/src")).unwrap();
  fs::write(dir.path().join(tool_file), "pub enum Rule {}\n").unwrap();

  let empty = BTreeMap::new();
  assert!(rust_declares_type(dir.path(), tool_file, "my_tool_pkg::rule::Rule", &empty).unwrap());
  assert!(!rust_declares_type(dir.path(), tool_file, "other_pkg::rule::Rule", &empty).unwrap());

  // Unregistered product crate must error rather than silently returning Ok(false).
  let err =
    rust_declares_type(dir.path(), "crates/actor/unknown/src/foo.rs", "fraktor_actor_unknown::foo::Foo", &empty)
      .unwrap_err();
  assert!(err.contains("not found in workspace crates"), "{err}");

  // Tool file without any Cargo.toml must error.
  let err = rust_declares_type(dir.path(), "tools/orphan/src/foo.rs", "orphan::foo::Foo", &empty).unwrap_err();
  assert!(err.contains("no Cargo.toml found"), "{err}");
}

/// The expected values are those of `fnmatch.fnmatchcase`, with which `scripts/lean_verify_ci.py`
/// selects the targets.
#[test]
fn a_glob_matches_what_fnmatchcase_matches() {
  let cases: [(&str, &[&str], &[&str]); 22] = [
    ("[a-z]", &["m", "a", "z"], &["M", "-", ""]),
    ("[!0-9]", &["a"], &["5", "", "ab"]),
    ("[abc]x", &["bx"], &["dx", "x"]),
    ("[]a]", &["]", "a"], &["[]a]", "b"]),
    ("[!]a]", &["b"], &["]", "a"]),
    ("[a-]", &["a", "-"], &["b"]),
    ("[-a]", &["-", "a"], &["b"]),
    ("[!-a]", &["b"], &["-", "a"]),
    ("[a-c-e]", &["b", "-", "e"], &["d"]),
    ("[z-a]", &[], &["z", "a", "-"]),
    ("[^a]", &["^", "a"], &["b"]),
    ("[a*?]", &["*", "?"], &["b"]),
    ("a[b", &["a[b"], &["ab"]),
    ("[", &["["], &["a"]),
    ("[]", &["[]"], &["a"]),
    ("[!]", &["[!]"], &["a"]),
    ("[a-z", &["[a-z"], &["m"]),
    ("[*", &["[", "[ab"], &["a"]),
    ("Foo[0-9]*.lean", &["Foo1.lean", "Foo12/Proofs.lean"], &["FooA.lean"]),
    ("*[0-9].lean", &["a1b2.lean"], &["a1b.lean"]),
    ("?[!/]*", &["ab"], &["a/b", "a"]),
    ("*a", &["*ba"], &["*b"]),
  ];
  for (pattern, matching, other) in cases {
    for text in matching {
      assert!(lean_targets::glob_matches(pattern, text), "{pattern} matches {text:?}");
    }
    for text in other {
      assert!(!lean_targets::glob_matches(pattern, text), "{pattern} does not match {text:?}");
    }
  }
}
