// SPDX-License-Identifier: Apache-2.0
//! Joins the inventories that the two shards of `check-tests-workspace` wrote about their own
//! halves into the one of the workspace. No shard builds the other half, so nothing but the unit
//! graph says whether both halves are there. The verdict is `check_domain::merge_group_split`.
use std::{collections::BTreeSet, fs, path::Path};

use check_domain::merge_group_split::{
  inventory_facts, inventory_verdict, InventoryVerdict, ShardCount, ShardInventory as Comparison,
};
use serde::{Deserialize, Serialize};

use super::{
  super::{unique, Result},
  baseline, binary_tests, current_head_revision, selected_and_ignored_names, validate_revision, workspace_record,
  write_inventory_artifact, Binary, InventoryArtifact, Record,
};
use crate::merge_group_split::{describe_suite, fault_lines, plans, suite, Suite};

#[cfg(test)]
#[path = "merged_test.rs"]
mod tests;

/// The test executables of one shard with their tests.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ShardInventory {
  pub(super) revision: String,
  pub(super) shard:    u32,
  pub(super) binaries: Vec<Binary>,
}

pub(super) fn suites(binaries: &[Binary]) -> BTreeSet<Suite> {
  binaries.iter().map(|binary| suite(&binary.package, &binary.kinds[0], &binary.target)).collect()
}

/// The inventory of `shard`, or nothing when it left none.
fn read(path: &Path, shard: u32, revision: &str) -> Result<Option<Vec<Binary>>> {
  if !path.exists() {
    return Ok(None);
  }
  let inventory: ShardInventory = serde_json::from_value(unique::parse(&fs::read_to_string(path)?)?)?;
  validate_revision(&inventory.revision, revision, "shard inventory")?;
  if inventory.shard != shard {
    return Err(format!("{} is the inventory of shard {}", path.display(), inventory.shard).into());
  }
  // Rejects an executable that is listed twice before the comparison by name hides it.
  binary_tests(&inventory.binaries)?;
  Ok(Some(inventory.binaries))
}

/// Joins both inventories when each lists exactly the test executables that its shard builds.
fn join(planned: [Vec<Suite>; 2], inventories: [Option<Vec<Binary>>; 2]) -> Result<Record> {
  let listed = inventories
    .each_ref()
    .map(|binaries| binaries.as_ref().map(|binaries| suites(binaries).into_iter().collect::<Vec<_>>()));
  let shards = [0, 1].map(|at| Comparison { planned: &planned[at], listed: listed[at].as_deref() });
  let facts = inventory_facts(&shards);
  let verdict = inventory_verdict(facts);
  if verdict != InventoryVerdict::Complete {
    let mut text = format!(
      "shard inventories: {verdict:?}: {} absent, {} unplanned, {} missing",
      facts.absent, facts.unplanned, facts.missing
    );
    for (shard, number) in shards.iter().zip(1..) {
      if shard.listed.is_none() {
        text.push_str(&format!("\n  absent: the inventory of shard {number}"));
        continue;
      }
      let unplanned = shard.unplanned().map(describe_suite).collect();
      text.push_str(&fault_lines(&format!("unplanned in shard {number}"), unplanned));
      text.push_str(&fault_lines(&format!("missing in shard {number}"), shard.missing().map(describe_suite).collect()));
    }
    return Err(text.into());
  }
  let record = workspace_record(inventories.into_iter().flatten().flatten().collect());
  selected_and_ignored_names(baseline(&record)?)?;
  Ok(record)
}

/// Writes the inventory of the workspace from those of shard 1 and shard 2, without a build.
pub(in crate::check) fn merge_inventories(dest: &Path, first: &Path, second: &Path) -> Result<()> {
  if dest.exists() {
    return Err("evidence path already exists".into());
  }
  let revision = current_head_revision()?;
  let inventories = [read(first, 1, &revision)?, read(second, 2, &revision)?];
  let planned = plans(ShardCount::Two)?.into_iter().map(|plan| plan.suites.into_iter().collect()).collect::<Vec<_>>();
  let planned = planned.try_into().map_err(|_| "the split does not have two shards")?;
  let record = join(planned, inventories)?;
  println!("shard inventories: Complete: {} test executables", record.binaries.len());
  write_inventory_artifact(dest, &InventoryArtifact { revision, record })
}
