// SPDX-License-Identifier: Apache-2.0
//! The weights of `check-tests-workspace`: the test executables that `cargo test --workspace`
//! builds in each package. Reading the manifests is enough, so the job `matrix-plan` compiles no
//! crate of the workspace.
use std::{path::Path, process::Command};

use check_domain::matrix_plan::{weight, Cost, Item};
use serde::Deserialize;

/// What one test executable takes to build and run on a runner of the `fraktor-pr` pool. Both
/// shards of a run on 2026-12-30 took 1277 seconds for 704 of them.
const EXECUTABLE: Cost = Cost { base: 0, longest: 0, test: 181 };

#[derive(Deserialize)]
struct Metadata {
  packages: Vec<Package>,
}

#[derive(Deserialize)]
struct Package {
  targets: Vec<Target>,
}

#[derive(Deserialize)]
struct Target {
  test: bool,
}

/// One item for each package that has a test executable, with its weight in seconds.
pub(super) fn items(root: &Path) -> Result<Vec<Item>, String> {
  let mut command = Command::new("cargo");
  command.args(["metadata", "--locked", "--no-deps", "--format-version", "1"]).current_dir(root);
  let ran = command.output().map_err(|error| format!("cargo metadata: {error}"))?;
  if !ran.status.success() {
    return Err(format!("cargo metadata exited {}: {}", ran.status, String::from_utf8_lossy(&ran.stderr)));
  }
  let metadata: Metadata = serde_json::from_slice(&ran.stdout).map_err(|error| format!("cargo metadata: {error}"))?;
  let executables = metadata.packages.iter().map(executables).filter(|count| *count > 0);
  Ok(executables.map(|count| Item { weight: weight(EXECUTABLE, count), shard: 0 }).collect())
}

/// The few targets that need a feature the workspace build leaves off count too: shard 1 runs them
/// in steps of their own.
fn executables(package: &Package) -> u64 {
  package.targets.iter().filter(|target| target.test).count() as u64
}
