// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  path::Path,
};

use check_domain::matrix_plan::{assign, automatic, heaviest, load, MatrixSize, BUDGET};
use workflows_domain::contract::TOOLS_STEPS;

use super::{outputs, tool_tests, tool_tests::TARGETS, MATRICES};
use crate::tool_replays;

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

/// A step or a part without a shard would run nowhere, and one on two shards would run twice.
#[test]
fn every_step_and_part_of_check_tools_gets_one_shard_of_each_matrix() {
  let owners = |text: &str| {
    let plan = plan("CHECK_TOOLS_SHARDS", text).unwrap();
    let line = plan.lines().find_map(|line| line.strip_prefix("check-tools-owners=")).unwrap();
    serde_json::from_str::<BTreeMap<String, u32>>(line).unwrap()
  };
  let parts = tool_replays::parts(Path::new(ROOT)).unwrap();
  let expected: BTreeSet<_> = TOOLS_STEPS.into_iter().map(str::to_owned).chain(parts).collect();
  for size in MatrixSize::ALL {
    let owners = owners(&size.number().to_string());
    assert_eq!(owners.keys().cloned().collect::<BTreeSet<_>>(), expected);
    let used: BTreeSet<_> = owners.values().copied().collect();
    assert_eq!(used, (1..=size.number()).collect(), "{owners:?}");
  }
}

/// No part keeps a shard waiting: the shards of the automatic plan end almost together, and the
/// heaviest part takes less than half of what one of them does.
#[test]
fn the_parts_of_check_tools_share_the_work_evenly() {
  let mut items = tool_tests::work(Path::new(ROOT)).unwrap().items;
  let size = automatic(&items, BUDGET);
  assign(&mut items, size);
  let loads: Vec<_> = (1..=size.number()).map(|shard| load(&items, shard)).collect();
  let (least, most) = (loads.iter().min().unwrap(), loads.iter().max().unwrap());
  assert!(most - least <= most / 20, "{loads:?}");
  assert!(heaviest(&items) <= 200, "{}", heaviest(&items));
}

/// A row for a target that is gone has no effect, and its name may be a typing error.
#[test]
fn every_measured_target_exists() {
  let parts = tool_replays::parts(Path::new(ROOT)).unwrap();
  for (target, _) in TARGETS {
    assert!(parts.contains(&format!("--test {target}")), "{target}");
  }
}
