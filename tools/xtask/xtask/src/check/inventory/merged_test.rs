// SPDX-License-Identifier: Apache-2.0
//! The join of the inventories of all shards. `tools/xtask/tests/workspace_shard_cli.rs` runs the
//! command.
use serde_json::json;
use tempfile::tempdir;

use super::*;

const REVISION: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn binary(package: &str, kind: &str, target: &str) -> Binary {
  Binary {
    package:  package.into(),
    manifest: format!("{package}/Cargo.toml"),
    target:   target.into(),
    kinds:    [kind.into()],
    listed:   true,
    mode:     "normal".into(),
    compiled: vec!["t".into()],
    ignored:  vec![],
    selected: vec!["t".into()],
  }
}

fn planned() -> Vec<Vec<Suite>> {
  vec![vec![suite("a", "lib", "a"), suite("a", "test", "early")], vec![suite("a", "test", "integration")]]
}

fn parts<const SHARDS: usize>(planned: Vec<Vec<Suite>>, inventories: [Option<Vec<Binary>>; SHARDS]) -> Vec<Part> {
  assert_eq!(planned.len(), SHARDS);
  planned.into_iter().zip(inventories).map(|(planned, inventory)| Part { planned, inventory }).collect()
}

fn first() -> Vec<Binary> {
  vec![binary("a", "lib", "a"), binary("a", "test", "early")]
}

fn second() -> Vec<Binary> {
  vec![binary("a", "test", "integration")]
}

#[test]
fn whole_halves_become_the_record_of_the_workspace() {
  let record = join(parts(planned(), [Some(first()), Some(second())])).unwrap();
  assert_eq!((record.job.as_str(), record.step.as_str()), ("check", "cargo test"));
  assert_eq!(record.command, ["cargo", "test", "--locked", "--workspace"]);
  let targets: Vec<_> = record.binaries.iter().map(|binary| binary.target.as_str()).collect();
  assert_eq!(targets, ["a", "early", "integration"]);
}

#[test]
fn every_difference_is_named_with_its_shard() {
  let mut swapped = first();
  swapped[1] = binary("a", "test", "integration");
  for (inventories, expected) in [
    (
      [None, Some(second())],
      "shard inventories: Absent: 1 absent, 0 unplanned, 2 missing\n  absent: the inventory of shard 1",
    ),
    (
      [None, None],
      "shard inventories: Absent: 2 absent, 0 unplanned, 3 missing\n  absent: the inventory of shard 1\n  absent: the \
       inventory of shard 2",
    ),
    (
      [Some(first()), Some(vec![])],
      "shard inventories: Missing: 0 absent, 0 unplanned, 1 missing\n  missing in shard 2: a integration (test)",
    ),
    (
      [Some(swapped), Some(second())],
      "shard inventories: Unplanned: 0 absent, 1 unplanned, 1 missing\n  unplanned in shard 1: a integration (test)\n  \
       missing in shard 1: a early (test)",
    ),
    // The kind counts: a test target with the name of the library is another executable.
    (
      [Some(vec![binary("a", "test", "a"), binary("a", "test", "early")]), Some(second())],
      "shard inventories: Unplanned: 0 absent, 1 unplanned, 1 missing\n  unplanned in shard 1: a a (test)\n  missing in \
       shard 1: a a (lib)",
    ),
  ] {
    assert_eq!(join(parts(planned(), inventories)).err().unwrap().to_string(), expected);
  }
}

#[test]
fn any_number_of_shards_joins_also_with_an_empty_part() {
  let whole = first().into_iter().chain(second()).collect();
  let one = join(parts(vec![planned().concat()], [Some(whole)])).unwrap();
  let mut four = planned();
  four.extend([vec![], vec![]]);
  let joined = join(parts(four.clone(), [Some(first()), Some(second()), Some(vec![]), Some(vec![])])).unwrap();
  for record in [one, joined] {
    assert_eq!(record.binaries.len(), 3);
  }
  let error = join(parts(four, [Some(first()), Some(second()), Some(vec![]), None])).err().unwrap().to_string();
  assert_eq!(
    error, "shard inventories: Absent: 1 absent, 0 unplanned, 0 missing\n  absent: the inventory of shard 4",
    "a shard with nothing to do reports too"
  );
}

#[test]
fn an_inventory_is_of_its_shard_and_commit_and_names_a_target_once() {
  let dir = tempdir().unwrap();
  let path = dir.path().join("inventory.json");
  let write = |inventory: ShardInventory| fs::write(&path, json!(inventory).to_string()).unwrap();
  let other = "b".repeat(40);
  let inventory = |shard, binaries| ShardInventory { revision: REVISION.into(), shard, binaries };
  let error = |shard, revision: &str| read(&path, shard, revision).err().unwrap().to_string();

  assert!(read(&path, 1, REVISION).unwrap().is_none());
  write(inventory(1, first()));
  assert_eq!(read(&path, 1, REVISION).unwrap().unwrap().len(), 2);
  assert!(error(2, REVISION).ends_with("inventory.json is the inventory of shard 1"));
  assert!(error(1, &other).starts_with("shard inventory revision mismatch"));
  write(inventory(2, vec![binary("a", "test", "integration"), binary("a", "test", "integration")]));
  assert!(error(2, REVISION).starts_with("invalid Cargo target"));
  let text = fs::read_to_string(&path).unwrap();
  fs::write(&path, text.replacen("\"shard\":2", "\"shard\":1,\"shard\":2", 1)).unwrap();
  assert!(error(2, REVISION).contains("duplicate key"));
}
