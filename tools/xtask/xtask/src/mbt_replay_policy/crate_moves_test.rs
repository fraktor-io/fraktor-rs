// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;

use super::*;

#[test]
fn rewrites_fixture_bytes_on_path_boundaries_and_detects_single_byte_change() {
  let moves = BTreeMap::from([
    ("crates/fraktor-actor".to_owned(), "crates/actor/bundle".to_owned()),
    ("crates/fraktor-actor-kernel".to_owned(), "crates/actor/kernel".to_owned()),
  ]);

  let base_fixture =
    br#"{"spec":"crates/fraktor-actor/specs/a.qnt","other":"crates/fraktor-actor-kernel/specs/b.qnt"}"#;
  let head_fixture = br#"{"spec":"crates/actor/bundle/specs/a.qnt","other":"crates/actor/kernel/specs/b.qnt"}"#;
  assert!(fixtures_match_after_move(base_fixture, head_fixture, &moves));

  let mutated_fixture = br#"{"spec":"crates/actor/bundle/specs/a.qnt","other":"crates/actor/kernel/specs/c.qnt"}"#;
  assert!(!fixtures_match_after_move(base_fixture, mutated_fixture, &moves));
}
