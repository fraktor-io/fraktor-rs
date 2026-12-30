// SPDX-License-Identifier: Apache-2.0
//! Structural contract of `fast-gates` and `fast-gates-aislop`, the two halves of the fast gates.
use serde_json::{json, Value};

use super::cargo_jobs::job_uses_cargo_build_jobs;

/// `success` only when the last step of both jobs succeeded. A skipped job leaves its output empty,
/// so the value names it and Fraktor CI Gate fails.
pub(super) const FAST_GATES_RESULT: &str = "${{ jobs.fast-gates.outputs.last-step-result == 'success' && jobs.fast-gates-aislop.outputs.last-step-result == 'success' && 'success' || format('gates {0}, aislop {1}', jobs.fast-gates.outputs.last-step-result, jobs.fast-gates-aislop.outputs.last-step-result) }}";

fn find_step(steps: &[Value], pred: impl Fn(&Value) -> bool) -> Option<usize> {
  steps.iter().position(pred)
}

fn uses(step: &Value, action: &str) -> bool {
  step["uses"].as_str().and_then(|used| used.strip_prefix(action)).is_some_and(|rest| rest.starts_with('@'))
}

/// A step without an `if` that runs exactly `run`.
fn runs(step: &Value, name: &str, run: &str) -> bool {
  step["name"] == name && step.get("if").is_none() && step["run"] == run
}

/// Whether the outcome of the last step, `id`, is the job's `last-step-result`.
fn reports_last_step(job: &Value, steps: &[Value], id: &str) -> bool {
  steps.last().is_some_and(|step| step["id"] == id)
    && job["outputs"]["last-step-result"] == format!("${{{{ steps.{id}.outcome }}}}")
    && steps.iter().all(|step| step.get("continue-on-error").is_none())
}

/// Every step is found, and in this order.
fn in_order(found: &[Option<usize>]) -> bool {
  found.iter().all(Option::is_some) && found.windows(2).all(|pair| pair[0] < pair[1])
}

pub(super) fn gates_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  job_uses_cargo_build_jobs("fast-gates", job, None, None)
    && reports_last_step(job, steps, "gates")
    && steps.last().is_some_and(|step| {
      runs(step, "Fast gates (python, ledger, license, hygiene)", "bash scripts/check_fast_gates.sh --skip-aislop")
    })
    && in_order(&[
      find_step(steps, |s| uses(s, "actions/checkout")),
      find_step(steps, |s| s["name"] == "Fetch the commits the gates compare with" && s["shell"] == "bash"),
      find_step(steps, |s| uses(s, "astral-sh/setup-uv")),
      find_step(steps, |s| {
        s["name"] == "cargo fmt"
          && s["if"] == "github.event_name == 'pull_request' && github.event.pull_request.draft"
          && s["run"] == "cargo fmt --check"
      }),
      find_step(steps, |s| uses(s, "actions/setup-node")),
      // Without this variable the script runs `npm ci`.
      find_step(steps, |s| {
        runs(s, "Pekko source", "bash tools/pekko-source/prepare_pekko_source.sh")
          && s["env"]["PEKKO_SOURCE_SKIP_NPM"] == "1"
      }),
      find_step(steps, |s| s["uses"] == "./.github/actions/cargo-make"),
    ])
}

/// `fast-gates` runs without `node_modules`, so the one gate test that needs the Quint CLI runs
/// here, after the step that proves the CLI is there.
const RELEASE_ORDER: &str = "test -x node_modules/.bin/quint
uv run --with pyyaml python3 .github/tests/test_release_workflow_shape.py \\
  WorkspaceDagAndQuintParityTests.test_quint_release_with_workspace_dependencies
";

/// `gates` is `fast-gates`: both jobs start on the same events, on the same runners.
pub(super) fn aislop_structural(gates: &Value, job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  ["needs", "if", "runs-on", "permissions", "timeout-minutes"].iter().all(|key| job[*key] == gates[*key])
    && job["permissions"] == json!({"contents":"read"})
    && job_uses_cargo_build_jobs("fast-gates-aislop", job, None, None)
    && reports_last_step(job, steps, "aislop")
    && steps.last().is_some_and(|step| runs(step, "check:aislop", "npm run check:aislop"))
    && in_order(&[
      find_step(steps, |s| uses(s, "actions/checkout")),
      find_step(steps, |s| uses(s, "astral-sh/setup-uv")),
      find_step(steps, |s| uses(s, "actions/setup-node")),
      find_step(steps, |s| uses(s, "j5ik2o/ci/actions/aislop-bootstrap-verify")),
      find_step(steps, |s| runs(s, "npm ci", "npm ci")),
      find_step(steps, |s| s["name"] == "Install pinned cargo-deny (#2675)" && s["shell"] == "bash"),
      find_step(steps, |s| {
        runs(
          s,
          "Dependency licenses (#2675)",
          "python3 scripts/check_cargo_deny_licenses_test.py\npython3 scripts/check_cargo_deny_licenses.py\n",
        )
      }),
      find_step(steps, |s| s["shell"] == "bash" && runs(s, "Release order in Quint", RELEASE_ORDER)),
    ])
}

#[cfg(test)]
#[path = "fast_gates_job_test.rs"]
mod tests;
