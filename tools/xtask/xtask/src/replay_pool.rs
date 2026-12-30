// SPDX-License-Identifier: Apache-2.0
//! `xtask replay-pool`: one shard of the quint job's MBT part (#2164), or with `--shard` one of the
//! itf-mbt job (#3430).
//!
//! It builds the suites of the shard one after another, records the tests of each for
//! `scripts/mbt_test_selection.py check` and `xtask mbt-trace-evidence`, and then runs all the
//! tests in one pool of processes, so that no suite waits for the last test of another.
//! `--check-selection` checks the lists that a run recorded.
mod listing;
mod plan;
mod pool;
mod suites;

use std::{
  env,
  path::{Path, PathBuf},
  process::{Command, ExitCode},
  time::Instant,
};

use check_domain::{
  matrix_plan::MatrixSize,
  replay_shards::{Shard, SHARDS},
};
pub(crate) use plan::items;
use plan::Plan;
use suites::SUITES;

#[cfg(test)]
#[path = "replay_pool_test.rs"]
mod tests;

pub(super) const JOB: &str = "quint";

/// A reason to stop, with the exit code of the command that failed.
struct Failure {
  code:    u8,
  message: String,
}

impl From<String> for Failure {
  fn from(message: String) -> Self {
    Self { code: 1, message }
  }
}

pub fn execute(args: &[String]) -> ExitCode {
  let done = match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
    | [] => live_shard().and_then(run),
    | ["--check-selection"] => live_shard().and_then(check_selection),
    | ["--shard", shard] => cached_shard(shard, Path::new(".")).and_then(run),
    | ["--shard", shard, "--check-selection"] => cached_shard(shard, Path::new(".")).and_then(check_selection),
    | _ => Err(Failure::from("usage: xtask replay-pool [--shard <K/N>] [--check-selection]".to_owned())),
  };
  done.unwrap_or_else(|failure| {
    eprintln!("::error::replay-pool: {}", failure.message);
    ExitCode::from(failure.code)
  })
}

fn run(plan: Plan) -> Result<ExitCode, Failure> {
  let root = env::current_dir().map_err(|error| format!("read the current directory: {error}"))?;
  let lists = lists_directory()?;
  let mut tests = Vec::new();
  for (index, suite) in SUITES.iter().enumerate().filter(|(_, suite)| plan.runs(suite)) {
    println!("::group::{}", suite.command().join(" "));
    let started = Instant::now();
    let listed = listing::build_and_list(suite, &root, &plan);
    let error = listed.as_ref().err().map(|failure| failure.message.as_str());
    let binaries = listed.as_deref().unwrap_or_default();
    let record = lists.join(format!("quint-mbt-{index:02}.json"));
    let recorded = listing::write_record(&record, suite, &plan, binaries, error);
    let before = tests.len();
    tests.extend(binaries.iter().flat_map(|binary| binary.selected_tests(suite)));
    println!("listed {} tests in {:.0}s", tests.len() - before, started.elapsed().as_secs_f64());
    println!("::endgroup::");
    recorded?;
    listed?;
  }
  // A job may have more shards than crate groups. A shard without a suite still records the plan,
  // so that `mbt-trace-evidence` can tell it from a shard that lost its lists.
  if plan.is_cached() && !SUITES.iter().any(|suite| plan.runs(suite)) {
    println!("shard {} has no suite", plan.label());
    listing::write_plan(&lists.join("quint-mbt-no-suite.json"), &plan)?;
  }
  Ok(ExitCode::from(pool::run(&tests, pool::processors())))
}

fn check_selection(plan: Plan) -> Result<ExitCode, Failure> {
  let mut command = Command::new("python3");
  command.args(["scripts/mbt_test_selection.py", "--job", JOB, "check", "--shard", &plan.label()]);
  for (unit, owner) in plan.unit_owners() {
    command.arg("--unit-owner").arg(format!("{unit}={owner}"));
  }
  let status = command.status().map_err(|error| format!("start the selection check: {error}"))?;
  Ok(ExitCode::from(pool::exit_code(status)))
}

fn live_shard() -> Result<Plan, Failure> {
  let number = shard_from(&variable("QUINT_SHARD"), &variable("QUINT_SHARDS"))?;
  Ok(Plan::live(Shard { number, shards: SHARDS }))
}

fn shard_from(shard: &str, shards: &str) -> Result<usize, String> {
  (1..=SHARDS).find(|number| shards == SHARDS.to_string() && shard == number.to_string()).ok_or_else(|| {
    format!("QUINT_SHARD and QUINT_SHARDS must name one of the {SHARDS} shards (got '{shard}' and '{shards}')")
  })
}

fn cached_shard(name: &str, root: &Path) -> Result<Plan, Failure> {
  let shards = |size: MatrixSize| (1..=size.number()).map(move |number| (number, size));
  let named = MatrixSize::ALL.into_iter().flat_map(shards);
  let shard = named.into_iter().find(|(number, size)| format!("{number}/{}", size.number()) == name);
  let (number, size) =
    shard.ok_or_else(|| format!("--shard must name a shard of 1, 2, 4, 8 or 16 as K/N (got '{name}')"))?;
  Ok(Plan::cached(number as usize, size, root)?)
}

fn variable(name: &str) -> String {
  env::var(name).unwrap_or_default()
}

fn lists_directory() -> Result<PathBuf, String> {
  let temp = env::var_os("RUNNER_TEMP").filter(|path| !path.is_empty());
  temp.map(|path| PathBuf::from(path).join("mbt-test-lists")).ok_or_else(|| "RUNNER_TEMP is not set".to_owned())
}
