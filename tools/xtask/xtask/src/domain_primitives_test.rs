// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, fs};

use tempfile::tempdir;

use super::*;

#[test]
fn matches_flat_and_two_level_crates_and_rejects_wrong_crate_name() {
  let dir = tempdir().unwrap();
  let flat_rel = "crates/fraktor-actor-kernel-domain/src/executor/decision.rs";
  let grouped_rel = "crates/actor/kernel-domain/src/executor/decision.rs";
  for rel in [flat_rel, grouped_rel] {
    let full = dir.path().join(rel);
    fs::create_dir_all(full.parent().unwrap()).unwrap();
    fs::write(&full, "pub struct Decision;\n").unwrap();
  }

  let flat_crates =
    BTreeMap::from([("crates/fraktor-actor-kernel-domain".to_owned(), "fraktor-actor-kernel-domain".to_owned())]);
  let grouped_crates =
    BTreeMap::from([("crates/actor/kernel-domain".to_owned(), "fraktor-actor-kernel-domain".to_owned())]);

  assert!(
    rust_declares_type(dir.path(), flat_rel, "fraktor_actor_kernel_domain::executor::Decision", &flat_crates).unwrap()
  );
  assert!(rust_declares_type(
    dir.path(),
    grouped_rel,
    "fraktor_actor_kernel_domain::executor::Decision",
    &grouped_crates
  )
  .unwrap());
  // Directory leaf `kernel_domain` must not pass when the crate package name is `fraktor-actor-kernel-domain`.
  assert!(!rust_declares_type(dir.path(), grouped_rel, "kernel_domain::executor::Decision", &grouped_crates).unwrap());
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
