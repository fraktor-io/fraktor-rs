// SPDX-License-Identifier: Apache-2.0
//! The shard tables of `scripts/quint_mbt_checks.py` agree with each other and with the matrix of
//! `scripts/ci_quint_parts.py`.
//!
//! The runner takes a suite's shard from `UNSHARDED_SUITES`, while the check that every replay has
//! run takes it from `UNIT_OWNERS`, where a package without an entry belongs to shard 1. When the
//! two differ, a shard fails only after it has run all its replays.

use std::{collections::BTreeMap, path::Path, process::Command};

use serde::Deserialize;

#[derive(Clone, Deserialize)]
struct Tables {
  matrix: u32,
  shards: u32,
  owners: BTreeMap<String, u32>,
  suites: Vec<(u32, String)>,
}

impl Tables {
  fn read() -> Self {
    let script = r#"
import json, sys
sys.path.insert(0, "scripts")
import ci_quint_parts, quint_mbt_checks as mbt
print(json.dumps({
    "matrix": len(ci_quint_parts.matrix_of(["mbt"])),
    "shards": mbt.SHARDS,
    "owners": mbt.UNIT_OWNERS,
    "suites": [(shard, command[command.index("-p") + 1]) for shard, _, command in mbt.UNSHARDED_SUITES],
}))
"#;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let output = Command::new("python3").current_dir(root).args(["-c", script]).output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).unwrap()
  }

  fn disagreements(&self) -> Vec<String> {
    let mut found = Vec::new();
    if self.matrix != self.shards {
      found.push(format!("the matrix has {} shards, the runner {}", self.matrix, self.shards));
    }
    for (shard, package) in &self.suites {
      let owner = self.owners.get(package).copied().unwrap_or(1);
      if owner != *shard {
        found.push(format!("{package} runs on shard {shard}, its owner is shard {owner}"));
      }
      if !(1..=self.shards).contains(shard) {
        found.push(format!("{package} runs on shard {shard} of {}", self.shards));
      }
    }
    for package in self.owners.keys().filter(|package| !self.suites.iter().any(|(_, suite)| suite == *package)) {
      found.push(format!("{package} has an owner and no suite"));
    }
    found
  }
}

#[test]
fn the_quint_mbt_shard_tables_agree() {
  let tables = Tables::read();
  assert!(!tables.suites.is_empty());
  assert_eq!(tables.disagreements(), Vec::<String>::new());
}

#[test]
fn each_disagreement_of_the_quint_mbt_shard_tables_is_named() {
  let tables = Tables {
    matrix: 3,
    shards: 3,
    owners: BTreeMap::from([("a".into(), 2), ("b".into(), 3)]),
    suites: vec![(2, "a".into()), (3, "b".into()), (1, "unlisted".into())],
  };
  assert_eq!(tables.disagreements(), Vec::<String>::new());
  let broken = |change: fn(&mut Tables)| {
    let mut changed = tables.clone();
    change(&mut changed);
    changed.disagreements()
  };
  assert_eq!(broken(|t| t.matrix = 5), ["the matrix has 5 shards, the runner 3"]);
  assert_eq!(broken(|t| t.suites[0].0 = 1), ["a runs on shard 1, its owner is shard 2"]);
  assert_eq!(
    broken(|t| {
      t.owners.insert("b".into(), 2);
    }),
    ["b runs on shard 3, its owner is shard 2"]
  );
  assert_eq!(
    broken(|t| {
      t.owners.remove("b");
    }),
    ["b runs on shard 3, its owner is shard 1"]
  );
  assert_eq!(broken(|t| t.suites[2].0 = 2), ["unlisted runs on shard 2, its owner is shard 1"]);
  assert_eq!(
    broken(|t| {
      t.suites.remove(1);
    }),
    ["b has an owner and no suite"]
  );
  assert_eq!(
    broken(|t| {
      t.suites[1].0 = 4;
      t.owners.insert("b".into(), 4);
    }),
    ["b runs on shard 4 of 3"]
  );
}
