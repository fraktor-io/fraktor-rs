// SPDX-License-Identifier: Apache-2.0
//! The shared sccache pilot: which jobs use it, and how its two secrets reach them.
use serde_json::{json, Value};

use super::Check;

const ACTION: &str = "./.github/actions/sccache-s3";
const JOBS: [&str; 4] = ["check-lints", "check-lints-build", "kernel-no-std", "no-std-reentry"];

fn position(steps: &[Value], found: impl Fn(&Value) -> bool) -> Option<usize> {
  steps.iter().position(found)
}

/// The cache starts before the first Cargo command, and its statistics are printed only when it is on.
fn job(name: &str, job: &Value) -> Check {
  let steps = job["steps"].as_array().map(Vec::as_slice).unwrap_or_default();
  let start = position(steps, |step| step["uses"] == ACTION).ok_or_else(|| format!("job {name} lacks {ACTION}"))?;
  let expected = json!({
    "id": "sccache",
    "uses": ACTION,
    "with": {
      "access-key-id": "${{ secrets.SCCACHE_S3_ACCESS_KEY_ID }}",
      "secret-access-key": "${{ secrets.SCCACHE_S3_SECRET_ACCESS_KEY }}"
    }
  });
  if steps[start] != expected {
    return Err(format!("job {name}: the {ACTION} step changed").into());
  }
  if position(steps, |step| step["run"].as_str().is_some_and(|run| run.contains("cargo "))).is_some_and(|at| at < start)
  {
    return Err(format!("job {name}: {ACTION} must come before the first Cargo command").into());
  }
  // rust-cache hashes RUSTC_WRAPPER and CARGO_* into its key, so runs with and without sccache
  // would not share a cache if the wrapper were set first.
  let rust_cache = |step: &Value| step["uses"].as_str().is_some_and(|uses| uses.starts_with("Swatinem/rust-cache@"));
  if position(steps, rust_cache).is_some_and(|at| at > start) {
    return Err(format!("job {name}: {ACTION} must come after Swatinem/rust-cache").into());
  }
  let stats = |step: &Value| {
    step["if"] == "${{ always() && steps.sccache.outputs.enabled == 'true' }}"
      && step["run"].as_str().is_some_and(|run| run.contains("sccache --show-stats") && run.trim().ends_with("|| true"))
  };
  if !position(steps, stats).is_some_and(|at| at > start) {
    return Err(format!("job {name} must print sccache --show-stats without failing").into());
  }
  Ok(())
}

pub(super) fn check(ci: &Value, caller: &Value) -> Check {
  for (name, value) in ci["jobs"].as_object().ok_or("missing jobs")? {
    if JOBS.contains(&name.as_str()) {
      job(name, value)?;
    } else if value["steps"].as_array().into_iter().flatten().any(|step| step["uses"] == ACTION) {
      return Err(format!("job {name} is not in the sccache pilot").into());
    }
  }
  // A called workflow sees only the secrets its caller passes. They stay optional: a fork has none.
  let declared = &ci["on"]["workflow_call"]["secrets"];
  let passed = &caller["jobs"]["ci"]["secrets"];
  for name in ["SCCACHE_S3_ACCESS_KEY_ID", "SCCACHE_S3_SECRET_ACCESS_KEY"] {
    if declared[name]["required"] != false {
      return Err(format!("ci.yml: workflow_call must declare {name} with required: false").into());
    }
    if passed[name] != format!("${{{{ secrets.{name} }}}}") {
      return Err(format!("main-pr-ci.yml: job ci must pass {name}").into());
    }
  }
  Ok(())
}
