// SPDX-License-Identifier: Apache-2.0
//! Structural contracts for adaptive bounded `CARGO_BUILD_JOBS`, `fast-gates`, and `quint` (#2169).
use serde_json::{json, Value};

use super::structural::{matches_lint_contract, LintStepContract};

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

fn find_step(steps: &[Value], pred: impl Fn(&Value) -> bool) -> Option<usize> {
  steps.iter().position(pred)
}

/// The driver comes from the base, so a change cannot loosen the check that judges it (#2222).
const BASE_BOUNDS: LintStepContract = LintStepContract {
  id:       "BaseQuintBounds",
  shell:    Some("bash"),
  env:      &[],
  commands: &[
    "base=\"HEAD^1\"",
    "base=\"$MBT_BASE_SHA\"",
    "git rev-parse --verify \"${base}^{commit}\" >/dev/null",
    "git show \"${base}:scripts/quint_spec_bounds_at_base.sh\" > \"$driver\"",
    "bash \"$driver\" \"$base\"",
  ],
};

pub(super) fn fast_gates_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  if steps.iter().any(|s| s.get("continue-on-error").is_some()) {
    return false;
  }
  if !job_uses_cargo_build_jobs("fast-gates", job, None, None) {
    return false;
  }
  let checkout = find_step(steps, |s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")));
  let fetch = find_step(steps, |s| s["name"] == "Fetch the commits the gates compare with" && s["shell"] == "bash");
  let uv = find_step(steps, |s| s["uses"].as_str().is_some_and(|u| u.starts_with("astral-sh/setup-uv@")));
  let cache = find_step(steps, |s| s["uses"].as_str().is_some_and(|u| u.starts_with("Swatinem/rust-cache@")));
  let fmt = find_step(steps, |s| {
    s["name"] == "cargo fmt"
      && s["if"] == "github.event_name == 'pull_request' && github.event.pull_request.draft"
      && s["run"] == "cargo fmt --check"
  });
  let node = find_step(steps, |s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/setup-node@")));
  let verify = find_step(steps, |s| {
    s["uses"].as_str().is_some_and(|u| u.starts_with("j5ik2o/ci/actions/aislop-bootstrap-verify@"))
  });
  let npm = find_step(steps, |s| s["name"] == "npm ci" && s["run"] == "npm ci");
  let pekko =
    find_step(steps, |s| s["name"] == "Pekko source" && s["run"] == "bash tools/pekko-source/prepare_pekko_source.sh");
  let makers = find_step(steps, |s| s["uses"] == "./.github/actions/cargo-make");
  let gates = find_step(steps, |s| {
    s["name"] == "Fast gates (python, ledger, license, hygiene)"
      && s.get("if").is_none()
      && s["run"] == "bash scripts/check_fast_gates.sh --skip-aislop"
  });
  let base_bounds = find_step(steps, |s| {
    s["id"] == BASE_BOUNDS.id
      && s["if"] == "github.event_name == 'pull_request' || github.event_name == 'merge_group'"
      && s.get("env").is_none()
      && matches_lint_contract(s, &BASE_BOUNDS)
  });
  if base_bounds.is_none() {
    eprintln!("expected reviewed step: {}", BASE_BOUNDS.id);
  }
  let deny_install = find_step(steps, |s| s["name"] == "Install pinned cargo-deny (#2675)" && s["shell"] == "bash");
  let deny_run = find_step(steps, |s| {
    s["name"] == "Dependency licenses (#2675)"
      && s.get("if").is_none()
      && s["run"].as_str().is_some_and(|run| {
        run.contains("python3 scripts/check_cargo_deny_licenses_test.py")
          && run.contains("python3 scripts/check_cargo_deny_licenses.py")
      })
  });
  let aislop_last = steps.last().is_some_and(|s| {
    s["name"] == "check:aislop" && s["id"] == "aislop" && s.get("if").is_none() && s["run"] == "npm run check:aislop"
  });
  matches!(
    (checkout, fetch, uv, cache, fmt, node, verify, npm, pekko, makers, gates, base_bounds, deny_install, deny_run),
    (
      Some(c),
      Some(_),
      Some(_),
      Some(_),
      Some(_),
      Some(n),
      Some(v),
      Some(i),
      Some(p),
      Some(m),
      Some(g),
      Some(bb),
      Some(di),
      Some(dr)
    ) if c < n && n < v && v < i && i < p && m < g && g < bb && di < dr
  ) && aislop_last
}
