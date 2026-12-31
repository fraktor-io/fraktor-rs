// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  path::Path,
};

use check_domain::matrix_plan::MatrixSize;
use workflows_domain::contract::TOOLS_STEPS;

use super::{outputs, MATRICES};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../..");

/// The plan when only `variable` is set.
fn plan(variable: &str, text: &str) -> Result<String, String> {
  outputs(Path::new(ROOT), |name| if name == variable { text.to_owned() } else { String::new() })
}

#[test]
fn each_variable_sets_the_shards_of_its_own_matrix() {
  let automatic = plan("", "").unwrap();
  for matrix in &MATRICES {
    for (text, shards) in [("1", "[1]"), ("2", "[1,2]"), ("16", "[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16]")] {
      let planned = plan(matrix.variable, text).unwrap();
      let own = |line: &&str| line.starts_with(&format!("{}-", matrix.job));
      let set: Vec<_> = planned.lines().filter(own).take(2).collect();
      assert_eq!(set, [format!("{}-shard-count={text}", matrix.job), format!("{}-shards-json={shards}", matrix.job)]);
      let others = |plan: &str| plan.lines().filter(|line| !own(line)).map(str::to_owned).collect::<Vec<_>>();
      assert_eq!(others(&planned), others(&automatic), "{} changes another matrix", matrix.variable);
    }
  }
}

#[test]
fn any_other_value_is_refused_on_one_line() {
  for matrix in &MATRICES {
    for text in ["0", "3", "32", "-4", "04", " 4", "4 ", "+4", "4.0", "four", "4\n8", "4\n::warning::x", "4294967298"] {
      let error = plan(matrix.variable, text).unwrap_err();
      let shown = text.replace('\n', "\\n");
      let variable = matrix.variable;
      let allowed = "but only 1, 2, 4, 8, 16 are allowed.";
      assert_eq!(error, format!("The repository variable {variable} is {shown}, {allowed}"));
    }
  }
}

#[test]
fn the_weights_of_today_give_the_sizes_of_the_documentation() {
  let sizes: Vec<_> =
    plan("", "").unwrap().lines().filter(|line| line.contains("-count=")).map(str::to_owned).collect();
  assert_eq!(sizes, ["check-tests-workspace-shard-count=2", "check-tools-shard-count=2", "itf-mbt-shard-count=4"]);
}

/// A step without a shard would run nowhere, and a step on two shards would run twice.
#[test]
fn every_step_of_check_tools_gets_one_shard_of_each_matrix() {
  let owners = |text: &str| {
    let plan = plan("CHECK_TOOLS_SHARDS", text).unwrap();
    let line = plan.lines().find_map(|line| line.strip_prefix("check-tools-owners=")).unwrap();
    serde_json::from_str::<BTreeMap<String, u32>>(line).unwrap()
  };
  for size in MatrixSize::ALL {
    let owners = owners(&size.number().to_string());
    assert_eq!(owners.keys().map(String::as_str).collect::<BTreeSet<_>>(), TOOLS_STEPS.into());
    assert!(owners.values().all(|shard| (1..=size.number()).contains(shard)), "{owners:?}");
    // The parts are fewer than sixteen, and a shard without one runs no step twice.
    let used: BTreeSet<_> = owners.values().collect();
    assert_eq!(used.len(), TOOLS_STEPS.len().min(size.number() as usize), "{owners:?}");
  }
  // The heaviest step has a shard for itself.
  let first: Vec<_> = owners("").into_iter().filter(|(_, shard)| *shard == 1).collect();
  assert_eq!(first, [("Workflow".to_owned(), 1)]);
}
