// SPDX-License-Identifier: Apache-2.0
use std::path::Path;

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
      let own = |line: &&str| line.starts_with(&format!("{}-shard", matrix.job));
      let set: Vec<_> = planned.lines().filter(own).collect();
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
  assert_eq!(sizes, ["check-tests-workspace-shard-count=2", "itf-mbt-shard-count=4"]);
}
