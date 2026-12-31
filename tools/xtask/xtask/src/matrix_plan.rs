// SPDX-License-Identifier: Apache-2.0
//! `xtask matrix-plan`: how many shards the test matrices of `ci.yml` get.
//!
//! A repository variable may name the number of each. Without one, the measured weights of the
//! items give it. `check_domain::matrix_plan` decides, and the shards of `itf-mbt` compute the same
//! assignment from the same committed data. `merge_group_split` assigns the test executables of
//! `check-tests-workspace`, because Cargo selects a test target by its name in every package.
use std::{collections::BTreeMap, env, error::Error, fs, io::Write, path::Path};

use check_domain::matrix_plan::{assign, size, Item, MatrixSize, Setting, BUDGET};
use serde_json::json;

use crate::replay_pool;

mod tool_tests;
mod workspace_tests;

#[cfg(test)]
#[path = "matrix_plan_test.rs"]
mod tests;

/// A job of `ci.yml` whose matrix has a planned number of shards.
struct Matrix {
  job:      &'static str,
  variable: &'static str,
  work:     fn(&Path) -> Result<Work, String>,
}

/// The parts of the work of a matrix.
struct Work {
  items: Vec<Item>,
  /// The names of the items when the workflow has to know the shard of each. Empty when only the
  /// shards compute what they run.
  names: Vec<String>,
}

impl Work {
  const fn unnamed(items: Vec<Item>) -> Self {
    Self { items, names: Vec::new() }
  }

  /// The shard of each named item.
  fn owners(mut self, size: MatrixSize) -> BTreeMap<String, u32> {
    assign(&mut self.items, size);
    self.names.into_iter().zip(self.items).map(|(name, item)| (name, item.shard)).collect()
  }
}

const MATRICES: [Matrix; 3] = [
  Matrix {
    job:      "check-tests-workspace",
    variable: "CHECK_TESTS_WORKSPACE_SHARDS",
    work:     |root| workspace_tests::items(root).map(Work::unnamed),
  },
  Matrix { job: "check-tools", variable: "CHECK_TOOLS_SHARDS", work: tool_tests::work },
  Matrix {
    job:      "itf-mbt",
    variable: "ITF_MBT_SHARDS",
    work:     |root| replay_pool::items(root).map(Work::unnamed),
  },
];

pub fn execute(args: &[String]) -> Result<(), Box<dyn Error>> {
  let [flag, output] = args else { return Err("usage: xtask matrix-plan --github-output <file>".into()) };
  if flag != "--github-output" {
    return Err("usage: xtask matrix-plan --github-output <file>".into());
  }
  let lines = outputs(&env::current_dir()?, |variable| env::var(variable).unwrap_or_default());
  let lines = lines.map_err(|message| format!("::error::{message}"))?;
  print!("{lines}");
  fs::OpenOptions::new().append(true).create(true).open(output)?.write_all(lines.as_bytes())?;
  Ok(())
}

/// The outputs of the job `matrix-plan`, or the first reason against them. No output is written
/// when one variable is refused.
fn outputs(root: &Path, variable: impl Fn(&str) -> String) -> Result<String, String> {
  let mut lines = String::new();
  for Matrix { job, variable: name, work } in &MATRICES {
    let setting = setting(name, &variable(name))?;
    let work = work(root)?;
    let size = size(setting, &work.items, BUDGET).ok_or_else(|| refused(name, &variable(name)))?;
    let shards: Vec<_> = (1..=size.number()).map(|shard| shard.to_string()).collect();
    lines += &format!("{job}-shard-count={}\n{job}-shards-json=[{}]\n", size.number(), shards.join(","));
    if !work.names.is_empty() {
      lines += &format!("{job}-owners={}\n", json!(work.owners(size)));
    }
  }
  Ok(lines)
}

/// The shard of each part of `check-tools` in a matrix of `size`, as `check-tools-owners` has it.
pub(crate) fn tool_owners(root: &Path, size: MatrixSize) -> Result<BTreeMap<String, u32>, String> {
  Ok(tool_tests::work(root)?.owners(size))
}

/// Reads `K/N`: shard K of the N shards of a matrix. A number has one form: `parse` alone would
/// also take `+1` and `01`.
pub(crate) fn parse_shard(part: &str) -> Result<(u32, MatrixSize), String> {
  let shards = |size: MatrixSize| (1..=size.number()).map(move |number| (number, size));
  let mut named = MatrixSize::ALL.into_iter().flat_map(shards);
  let sizes = || MatrixSize::ALL.map(|size| size.number().to_string()).join(", ");
  named
    .find(|(number, size)| part == format!("{number}/{}", size.number()))
    .ok_or_else(|| format!("shard {part:?} is not K/N with N one of {} and K from 1 to N", sizes()))
}

/// A number counts only as its plain digits, so `04`, `+4` and `4 ` are refused.
fn setting(name: &str, text: &str) -> Result<Setting, String> {
  if text.is_empty() {
    return Ok(Setting::Automatic);
  }
  let number = text.parse::<u32>().ok().filter(|number| number.to_string() == text);
  number.map(Setting::Shards).ok_or_else(|| refused(name, text))
}

/// One line, whatever the text has: it must not carry another workflow command.
fn refused(name: &str, text: &str) -> String {
  let sizes = MatrixSize::ALL.map(|size| size.number().to_string()).join(", ");
  format!("The repository variable {name} is {}, but only {sizes} are allowed.", text.escape_debug())
}
