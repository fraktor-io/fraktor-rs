// SPDX-License-Identifier: Apache-2.0
//! Structural contracts for adaptive bounded `CARGO_BUILD_JOBS` (#2169).
use serde_json::{json, Value};

pub(super) const CARGO_BUILD_JOBS_ACTION: &str = "./.github/actions/cargo-build-jobs";

fn line_overrides_cargo_jobs(line: &str) -> bool {
  let tokens: Vec<&str> = line.split_whitespace().collect();
  if tokens.iter().any(|tok| tok.starts_with("CARGO_BUILD_JOBS=")) {
    return true;
  }
  let mut i = 0;
  while i < tokens.len() {
    if tokens[i] == "cargo" {
      i += 1;
      while i < tokens.len() && !matches!(tokens[i], "--" | "&&" | "||" | ";" | "|") {
        let tok = tokens[i];
        if tok == "-j"
          || tok == "--jobs"
          || tok.starts_with("--jobs=")
          || tok.strip_prefix("-j").is_some_and(|rest| !rest.is_empty())
        {
          return true;
        }
        i += 1;
      }
    }
    i += 1;
  }
  false
}

pub(super) fn has_inline_cargo_jobs_override(run: &str) -> bool {
  run
    .replace("\\\r\n", " ")
    .replace("\\\n", " ")
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty() && !line.starts_with('#'))
    .any(line_overrides_cargo_jobs)
}

fn step_runs_cargo_workload(step: &Value) -> bool {
  step["run"].as_str().is_some_and(|run| {
    run.contains("cargo ")
      || run.contains("makers ")
      || run.contains("scripts/syn_check.sh")
      || run.contains("scripts/check_fast_gates.sh")
      || run.contains("npm run check:aislop")
  })
}

pub(super) fn job_uses_cargo_build_jobs(
  job_name: &str,
  job: &Value,
  expected_divisor: Option<&str>,
  expected_if: Option<&str>,
) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  if job["env"].get("CARGO_BUILD_JOBS").is_some() {
    eprintln!("job {job_name} must not override CARGO_BUILD_JOBS in env");
    return false;
  }
  if steps.iter().any(|s| {
    s["env"].get("CARGO_BUILD_JOBS").is_some() || s["run"].as_str().is_some_and(has_inline_cargo_jobs_override)
  }) {
    eprintln!("job {job_name} must inherit CARGO_BUILD_JOBS without inline -j/--jobs overrides");
    return false;
  }
  let rust_idx = steps.iter().position(|s| s["uses"] == "./.github/actions/workspace-rust");
  let jobs_idx = steps.iter().position(|s| {
    let with_ok = match expected_divisor {
      | None => s.get("with").is_none(),
      | Some(divisor) => s["with"] == json!({"divisor": divisor}),
    };
    s["uses"] == CARGO_BUILD_JOBS_ACTION
      && s.get("continue-on-error").is_none()
      && s.get("if").and_then(Value::as_str) == expected_if
      && with_ok
  });
  let first_cargo_idx = steps.iter().position(step_runs_cargo_workload);
  let ordered = match (rust_idx, jobs_idx) {
    | (Some(r), Some(j)) => r < j && first_cargo_idx.is_none_or(|c| j < c),
    | _ => false,
  };
  if !ordered {
    eprintln!("expected {CARGO_BUILD_JOBS_ACTION} before Cargo steps in job {job_name}");
    return false;
  }
  true
}

pub(super) fn guarded_cargo_jobs_ok(jobs: &Value) -> bool {
  job_uses_cargo_build_jobs("no-std-reentry", &jobs["no-std-reentry"], None, None)
    && job_uses_cargo_build_jobs("kernel-no-std", &jobs["kernel-no-std"], None, None)
}
