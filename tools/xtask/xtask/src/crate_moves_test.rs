// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;

use super::{super::workspace_crates::WorkspaceCrate, *};

fn ws_crate(name: &str, rel_dir: &str) -> WorkspaceCrate {
  WorkspaceCrate { name: name.to_owned(), rel_dir: rel_dir.to_owned() }
}

#[test]
fn parses_package_name_and_rejects_invalid_manifest() {
  assert_eq!(parse_manifest_package_name("[package]\nname = \"fraktor-actor\"\n", "test").unwrap(), "fraktor-actor");
  assert!(parse_manifest_package_name("[package]\nversion = \"0.1.0\"\n", "test").is_err());
  assert!(parse_manifest_package_name("[package\n", "test").is_err());
}

#[test]
fn parses_ls_tree_manifests_and_rejects_direct_crates_manifest() {
  let raw = b"100644 blob aaa\tcrates/fraktor-actor/Cargo.toml\x00100644 blob bbb\tcrates/fraktor-actor/src/lib.rs\x00";
  assert_eq!(parse_ls_tree_manifests(raw).unwrap(), vec!["crates/fraktor-actor/Cargo.toml"]);

  let bad = b"100644 blob aaa\tcrates/Cargo.toml\x00";
  assert!(parse_ls_tree_manifests(bad).unwrap_err().contains("crates/Cargo.toml"));
}

#[test]
fn computes_moves_and_avoids_prefix_confusion() {
  let base = vec![
    ws_crate("fraktor-actor", "crates/fraktor-actor"),
    ws_crate("fraktor-actor-kernel", "crates/fraktor-actor-kernel"),
  ];
  let head =
    vec![ws_crate("fraktor-actor", "crates/actor/bundle"), ws_crate("fraktor-actor-kernel", "crates/actor/kernel")];
  let moves = compute_crate_moves(&base, &head).unwrap();
  assert_eq!(moves.get("crates/fraktor-actor").map(String::as_str), Some("crates/actor/bundle"));
  assert_eq!(moves.get("crates/fraktor-actor-kernel").map(String::as_str), Some("crates/actor/kernel"));

  assert_eq!(rewrite_path("crates/fraktor-actor/specs/a.qnt", &moves), "crates/actor/bundle/specs/a.qnt");
  assert_eq!(rewrite_path("crates/fraktor-actor-kernel/specs/a.qnt", &moves), "crates/actor/kernel/specs/a.qnt");
}

#[test]
fn rejects_non_one_to_one_destination_source_and_nested_collisions() {
  let base = vec![ws_crate("pkg-a", "crates/a"), ws_crate("pkg-b", "crates/b")];
  let head = vec![ws_crate("pkg-a", "crates/b"), ws_crate("pkg-b", "crates/c")];
  assert!(compute_crate_moves(&base, &head).unwrap_err().contains("collides with base crate"));

  let base_occ = vec![ws_crate("pkg-a", "crates/a")];
  let head_occ = vec![ws_crate("pkg-a", "crates/x"), ws_crate("pkg-c", "crates/a")];
  assert!(compute_crate_moves(&base_occ, &head_occ).unwrap_err().contains("occupied by head crate"));

  let base_nested = vec![ws_crate("pkg-a", "crates/a"), ws_crate("pkg-b", "crates/b")];
  let head_nested = vec![ws_crate("pkg-a", "crates/group"), ws_crate("pkg-b", "crates/group/sub")];
  assert!(compute_crate_moves(&base_nested, &head_nested).unwrap_err().contains("ambiguous nested destination"));

  // '-' sorts before '/', so crates/a-b sits between crates/a and crates/a/b in lexical order.
  let base_hyphen =
    vec![ws_crate("pkg-a", "crates/x"), ws_crate("pkg-ab", "crates/y"), ws_crate("pkg-sub", "crates/z")];
  let head_hyphen =
    vec![ws_crate("pkg-a", "crates/a"), ws_crate("pkg-ab", "crates/a-b"), ws_crate("pkg-sub", "crates/a/b")];
  assert!(compute_crate_moves(&base_hyphen, &head_hyphen).unwrap_err().contains("ambiguous nested destination"));
}

#[test]
fn package_rename_produces_no_move_for_renamed_crate() {
  let base = vec![ws_crate("pkg-a", "crates/a")];
  let head = vec![ws_crate("pkg-a-renamed", "crates/group/a")];
  let moves = compute_crate_moves(&base, &head).unwrap();
  assert_eq!(moves, BTreeMap::new());
}
