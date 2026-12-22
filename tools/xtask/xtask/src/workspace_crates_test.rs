// SPDX-License-Identifier: Apache-2.0
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::{collections::BTreeSet, fs};

use serde_json::json;
use tempfile::tempdir;

use super::*;

fn synthetic_metadata(root: &str, entries: &[(&str, &str)]) -> Value {
  let mut member_ids = Vec::new();
  let mut packages = Vec::new();
  for (name, rel_dir) in entries {
    let id = format!("path+file://{root}/{rel_dir}#{name}@0.1.0");
    member_ids.push(json!(id));
    packages.push(json!({
      "id": id,
      "name": name,
      "manifest_path": format!("{root}/{rel_dir}/Cargo.toml"),
    }));
  }
  json!({
    "workspace_root": root,
    "workspace_members": member_ids,
    "packages": packages
  })
}

#[test]
fn parses_flat_and_grouped_layouts_with_identical_names() {
  let flat = parse_product_crates(&synthetic_metadata(
    "/repo",
    &[
      ("fraktor-actor-kernel", "crates/fraktor-actor-kernel"),
      ("fraktor-testkit", "crates/fraktor-testkit"),
      ("fraktor-examples", "examples"),
    ],
  ))
  .unwrap();

  let grouped = parse_product_crates(&synthetic_metadata(
    "/repo",
    &[
      ("fraktor-actor-kernel", "crates/actor/kernel"),
      ("fraktor-testkit", "crates/actor/testkit"),
      ("fraktor-examples", "examples"),
    ],
  ))
  .unwrap();

  assert_eq!(flat.len(), 2);
  assert_eq!(
    flat.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
    grouped.iter().map(|c| c.name.as_str()).collect::<Vec<_>>()
  );
}

#[test]
fn rejects_duplicate_name_duplicate_dir_and_invalid_paths() {
  let dup_name = synthetic_metadata(
    "/repo",
    &[("fraktor-actor-kernel", "crates/actor/kernel"), ("fraktor-actor-kernel", "crates/stream/kernel")],
  );
  assert!(parse_product_crates(&dup_name).unwrap_err().contains("duplicate workspace package name"));

  let dup_dir = synthetic_metadata(
    "/repo",
    &[("fraktor-actor-kernel", "crates/actor/kernel"), ("fraktor-stream-kernel", "crates/actor/kernel")],
  );
  assert!(parse_product_crates(&dup_dir).unwrap_err().contains("duplicate workspace crate directory"));

  let direct_crates = synthetic_metadata("/repo", &[("bad", "crates")]);
  assert!(parse_product_crates(&direct_crates).unwrap_err().contains("directly at crates/Cargo.toml"));

  let outside = json!({
    "workspace_root": "/repo",
    "workspace_members": ["id1"],
    "packages": [{
      "id": "id1",
      "name": "escape",
      "manifest_path": "/other/crates/escape/Cargo.toml",
    }]
  });
  assert!(parse_product_crates(&outside).unwrap_err().contains("outside workspace_root"));
}

#[test]
fn property_order_depth_and_missing_crate_completeness() {
  let mut seed: u64 = 0x5EED_2184_1234_5678;
  let mut next = || {
    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    (seed >> 33) as usize
  };

  let groups = ["actor", "stream", "remote", "edge", "config"];
  let roles = ["kernel", "port", "bundle", "testkit"];

  for trial in 0..64 {
    let count = 3 + (next() % 6);
    let mut specs = Vec::new();
    let mut used_names = BTreeSet::new();
    let mut used_dirs = BTreeSet::new();
    for idx in 0..count {
      let g = groups[next() % groups.len()];
      let r = roles[next() % roles.len()];
      let name = format!("fraktor-{g}-{r}-{idx}");
      let rel_dir = match 1 + (next() % 3) {
        | 1 => format!("crates/{name}"),
        | 2 => format!("crates/{g}/{r}-{idx}"),
        | _ => format!("crates/{g}/sub/{r}-{idx}"),
      };
      if used_names.insert(name.clone()) && used_dirs.insert(rel_dir.clone()) {
        specs.push((name, rel_dir));
      }
    }

    let entries: Vec<(&str, &str)> = specs.iter().map(|(n, d)| (n.as_str(), d.as_str())).collect();
    let inv_a = parse_product_crates(&synthetic_metadata("/ws", &entries)).unwrap();

    // Order-independent under package permutation.
    let mut shuffled = entries.clone();
    for i in (1..shuffled.len()).rev() {
      let j = next() % (i + 1);
      shuffled.swap(i, j);
    }
    let inv_b = parse_product_crates(&synthetic_metadata("/ws", &shuffled)).unwrap();
    assert_eq!(inv_a, inv_b, "trial {trial}: permutation changed output");
    assert_eq!(inv_a.len(), specs.len(), "trial {trial}: depth dropped a crate");

    // Hiding any subset reports every hidden crate name, sorted.
    let mut hidden = Vec::new();
    let mut visited = BTreeSet::new();
    for (i, c) in inv_a.iter().enumerate() {
      if i == 0 || next() % 3 == 0 {
        hidden.push(c.name.as_str());
      } else {
        visited.insert(c.name.clone());
      }
    }
    hidden.sort_unstable();
    assert_eq!(missing_crates(&inv_a, &visited), hidden, "trial {trial}");
  }
}

#[test]
fn load_product_crates_rejects_unregistered_and_nested_manifests() {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = [\"crates/actor/kernel\"]\nresolver = \"2\"\n").unwrap();
  let write_pkg = |dir: &str, name: &str| {
    let src = root.join(dir).join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(
      root.join(dir).join("Cargo.toml"),
      format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
    )
    .unwrap();
    fs::write(src.join("lib.rs"), "pub fn ok() {}\n").unwrap();
  };
  write_pkg("crates/actor/kernel", "fraktor-actor-kernel");
  assert_eq!(load_product_crates(root).unwrap().len(), 1);

  // Add an unregistered sibling crate and a nested crate under crates/.
  write_pkg("crates/actor/rogue", "fraktor-actor-rogue");
  write_pkg("crates/actor/kernel/nested", "fraktor-actor-nested");
  let err = load_product_crates(root).unwrap_err();
  assert!(err.contains("crates/actor/rogue/Cargo.toml"), "{err}");
  assert!(err.contains("crates/actor/kernel/nested/Cargo.toml"), "{err}");
}

#[test]
fn load_product_crates_checks_dot_dirs_and_skips_target() {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = [\"crates/actor/kernel\"]\nresolver = \"2\"\n").unwrap();
  let write_pkg = |dir: &str, name: &str| {
    let src = root.join(dir).join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(
      root.join(dir).join("Cargo.toml"),
      format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
    )
    .unwrap();
    fs::write(src.join("lib.rs"), "pub fn ok() {}\n").unwrap();
  };
  write_pkg("crates/actor/kernel", "fraktor-actor-kernel");
  // Build output under `target` is skipped.
  write_pkg("crates/actor/kernel/target/package/demo-0.1.0", "demo");
  assert_eq!(load_product_crates(root).unwrap().len(), 1);

  // Dot-prefixed directories under `crates/` must not be skipped.
  write_pkg("crates/.hidden", "hidden-rogue");
  let err = load_product_crates(root).unwrap_err();
  assert!(err.contains("crates/.hidden/Cargo.toml"), "{err}");
}

#[cfg(unix)]
#[test]
fn load_product_crates_handles_symlinks_and_cycles_under_crates() {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = [\"crates/actor/kernel\"]\nresolver = \"2\"\n").unwrap();
  let write_pkg = |dir: &str, name: &str| {
    let src = root.join(dir).join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(
      root.join(dir).join("Cargo.toml"),
      format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
    )
    .unwrap();
    fs::write(src.join("lib.rs"), "pub fn ok() {}\n").unwrap();
  };
  write_pkg("crates/actor/kernel", "fraktor-actor-kernel");
  write_pkg("external/rogue", "external-rogue");

  // Symlinks resolving to a registered member and symlink cycles must pass and terminate.
  symlink(root.join("crates/actor/kernel"), root.join("crates/alias_dir")).unwrap();
  fs::create_dir_all(root.join("crates/alias_manifest")).unwrap();
  symlink(root.join("crates/actor/kernel/Cargo.toml"), root.join("crates/alias_manifest/Cargo.toml")).unwrap();
  symlink(root.join("crates"), root.join("crates/actor/kernel/loop_crates")).unwrap();
  assert_eq!(load_product_crates(root).unwrap().len(), 1);

  // Symlinked directory pointing to an unregistered crate must fail.
  symlink(root.join("external/rogue"), root.join("crates/linked_rogue")).unwrap();
  let dir_err = load_product_crates(root).unwrap_err();
  assert!(dir_err.contains("crates/linked_rogue/Cargo.toml"), "{dir_err}");
  fs::remove_file(root.join("crates/linked_rogue")).unwrap();

  // Symlinked Cargo.toml pointing to an unregistered manifest must fail.
  fs::create_dir_all(root.join("crates/linked_manifest")).unwrap();
  symlink(root.join("external/rogue/Cargo.toml"), root.join("crates/linked_manifest/Cargo.toml")).unwrap();
  let file_err = load_product_crates(root).unwrap_err();
  assert!(file_err.contains("crates/linked_manifest/Cargo.toml"), "{file_err}");
  fs::remove_dir_all(root.join("crates/linked_manifest")).unwrap();

  // Dangling symlink under crates/ must fail rather than being silently skipped.
  symlink(root.join("external/does_not_exist"), root.join("crates/dangling_link")).unwrap();
  let dangling_err = load_product_crates(root).unwrap_err();
  assert!(dangling_err.contains("dangling_link"), "{dangling_err}");
}

#[test]
fn find_crate_for_path_respects_slash_boundaries_and_longest_match() {
  let crates = parse_product_crates(&synthetic_metadata(
    "/repo",
    &[
      ("fraktor-actor-kernel", "crates/actor/kernel"),
      ("fraktor-actor-kernel-domain", "crates/actor/kernel-domain"),
      ("fraktor-actor", "crates/actor"),
    ],
  ))
  .unwrap();

  let (krate, rest) = find_crate_for_path(&crates, "crates/actor/kernel-domain/src/lib.rs").unwrap();
  assert_eq!(krate.name, "fraktor-actor-kernel-domain");
  assert_eq!(rest, "src/lib.rs");

  let (krate, rest) = find_crate_for_path(&crates, "./crates/actor/kernel/specs/actor.qnt").unwrap();
  assert_eq!(krate.name, "fraktor-actor-kernel");
  assert_eq!(rest, "specs/actor.qnt");

  let (krate, rest) = find_crate_for_path(&crates, "crates/actor/src/lib.rs").unwrap();
  assert_eq!(krate.name, "fraktor-actor");
  assert_eq!(rest, "src/lib.rs");

  assert!(find_crate_for_path(&crates, "crates/actor").is_none());
  assert!(find_crate_for_path(&crates, "crates/actor/").is_none());
  assert!(find_crate_for_path(&crates, "crates/actor/kernel-extra/src/lib.rs")
    .is_some_and(|(c, _)| c.name == "fraktor-actor"));
  assert!(find_crate_for_path(&crates, "tools/xtask/src/lib.rs").is_none());

  // Without a parent `crates/actor` crate, `kernel-extra` and bare `kernel` must not match `kernel`.
  let sibling_only = parse_product_crates(&synthetic_metadata(
    "/repo",
    &[("fraktor-actor-kernel", "crates/actor/kernel"), ("fraktor-actor-kernel-domain", "crates/actor/kernel-domain")],
  ))
  .unwrap();
  assert!(find_crate_for_path(&sibling_only, "crates/actor/kernel").is_none());
  assert!(find_crate_for_path(&sibling_only, "crates/actor/kernel/").is_none());
  assert!(find_crate_for_path(&sibling_only, "crates/actor/kernel-extra/src/lib.rs").is_none());
}
