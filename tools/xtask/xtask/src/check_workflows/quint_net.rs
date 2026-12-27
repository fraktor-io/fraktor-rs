// SPDX-License-Identifier: Apache-2.0
//! Structural workflow contract for `.github/workflows/quint-net.yml` (#1349, #1983, #2117).

use std::collections::BTreeSet;

use serde_json::{json, Value};

const QUINT_NET_CONTRACT: &str = "quint-net.yml: the dispatch handoff or publication policy changed (#1349)";
const QUINT_NET_WATCH_CMD: &str = r#"cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-net watch "$RUN_URL" >> "$GITHUB_OUTPUT""#;
const QUINT_NET_PUBLISH_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-net publish";
const QUINT_NET_SWEEP_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-net sweep";
const QUINT_NET_REHEARSE_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-net rehearse";
/// The workflows whose failures on `main` open an issue (#2219, #2235, #2241). README.md of the
/// workflows gives the reason for each workflow left out.
const REPORTED_WORKFLOWS: [&str; 17] = [
  "CI",
  "Main Smoke",
  "Quint Verify",
  "Docs deploy",
  "Ignored tests",
  "Fuzz",
  "Linux line coverage",
  "Lean Verify",
  "Requirements trace daily",
  "Spec port gaps",
  "SonarQube Cloud",
  "Actor Compare Benchmarks",
  "Stream Compare Benchmarks",
  "Security",
  "CodeQL",
  "Scorecard",
  "Line count",
];

fn normalize_ws(value: &Value) -> String {
  value.as_str().unwrap_or("").split_whitespace().collect::<Vec<_>>().join(" ")
}

fn has_checkout_and_rust(steps: &[Value]) -> bool {
  let checkout_ok = steps.first().is_some_and(|s| {
    s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")) && s["with"]["persist-credentials"] == false
  });
  let rust_ok = steps.get(1).is_some_and(|s| s["uses"] == "./.github/actions/workspace-rust");
  let no_continue = steps.iter().all(|s| s.get("continue-on-error").is_none());
  checkout_ok && rust_ok && no_continue
}

fn publisher_ok(job: &Value, expected_if: &str, expected_env: &Value, command: &str) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let last_ok = steps.len() == 3
    && steps
      .last()
      .is_some_and(|s| s["run"] == command && &s["env"] == expected_env && s.get("if").is_none());
  normalize_ws(&job["if"]) == expected_if
    && job["concurrency"] == json!({"group": "quint-net", "queue": "max"})
    && job["permissions"] == json!({"actions": "read", "checks": "read", "contents": "read", "issues": "write"})
    && job["runs-on"] == "ubuntu-latest"
    && job["timeout-minutes"] == 15
    && job.get("continue-on-error").is_none()
    && has_checkout_and_rust(steps)
    && last_ok
}

/// A person can start the rehearsal on any branch, so it must hold no write permission.
fn rehearse_ok(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  normalize_ws(&job["if"])
    == "${{ github.event_name == 'workflow_dispatch' && github.actor != 'github-actions[bot]' }}"
    && job["permissions"] == json!({"actions": "read", "checks": "read", "contents": "read", "issues": "read"})
    && job["runs-on"] == "ubuntu-latest"
    && job["timeout-minutes"] == 15
    && job.get("continue-on-error").is_none()
    && steps.len() == 3
    && has_checkout_and_rust(steps)
    && steps[2].get("if").is_none()
    && steps[2]["run"] == QUINT_NET_REHEARSE_CMD
    && steps[2]["env"] == json!({"GH_TOKEN": "${{ github.token }}"})
}

fn watch_ok(watch: &Value) -> bool {
  let Some(steps) = watch["steps"].as_array() else { return false };
  normalize_ws(&watch["if"])
    == "${{ github.event_name == 'workflow_dispatch' && github.ref == 'refs/heads/main' && github.actor == 'github-actions[bot]' }}"
    && watch["permissions"] == json!({"actions": "read", "contents": "read"})
    && watch["runs-on"] == "ubuntu-latest"
    && watch.get("concurrency").is_none()
    && watch.get("continue-on-error").is_none()
    && watch["outputs"]
      == json!({
        "id": "${{ steps.result.outputs.id }}",
        "sha": "${{ steps.result.outputs.sha }}",
        "report": "${{ steps.result.outputs.report }}"
      })
    && steps.len() == 3
    && has_checkout_and_rust(steps)
    && steps[2]["id"] == "result"
    && steps[2].get("if").is_none()
    && steps[2]["run"] == QUINT_NET_WATCH_CMD
    && steps[2]["env"] == json!({"GH_TOKEN": "${{ github.token }}", "RUN_URL": "${{ inputs.run_url }}"})
}

pub(super) fn check(doc: &Value) -> Result<(), String> {
  let expected_on = json!({
    "workflow_dispatch": {
      "inputs": {
        "run_url": {
          "description": "Run returned by Heavy Dispatch. Leave it empty for a rehearsal",
          "type": "string",
          "required": false
        }
      }
    },
    "schedule": [{"cron": "29 * * * *"}],
    "workflow_run": {
      "workflows": REPORTED_WORKFLOWS,
      "types": ["completed"],
      "branches": ["main"]
    }
  });
  let jobs = doc["jobs"].as_object().ok_or(QUINT_NET_CONTRACT)?;
  let names: BTreeSet<&str> = jobs.keys().map(String::as_str).collect();
  let expected_names: BTreeSet<&str> = ["report", "report-dispatched", "watch", "report-hourly", "sweep", "rehearse"].into_iter().collect();
  if doc["on"] != expected_on || doc["permissions"] != json!({}) || names != expected_names {
    return Err(QUINT_NET_CONTRACT.into());
  }
  let wf_run_env = json!({
    "GH_TOKEN": "${{ github.token }}",
    "RUN_ID": "${{ github.event.workflow_run.id }}",
    "RUN_ATTEMPT": "${{ github.event.workflow_run.run_attempt }}",
    "RUN_URL": "${{ github.event.workflow_run.html_url }}",
    "HEAD_SHA": "${{ github.event.workflow_run.head_sha }}"
  });
  let hourly_env = json!({
    "GH_TOKEN": "${{ github.token }}",
    "RUN_ID": "${{ needs.watch.outputs.id }}",
    "RUN_ATTEMPT": "1",
    "RUN_URL": "${{ inputs.run_url }}",
    "HEAD_SHA": "${{ needs.watch.outputs.sha }}"
  });
  let report_ok = publisher_ok(
    &jobs["report"],
    "${{ (github.event.workflow_run.event == 'schedule' || github.event.workflow_run.event == 'push') && github.event.workflow_run.head_branch == 'main' && (github.event.workflow_run.conclusion == 'failure' || github.event.workflow_run.conclusion == 'timed_out' || github.event.workflow_run.conclusion == 'cancelled') }}",
    &wf_run_env,
    QUINT_NET_PUBLISH_CMD,
  );
  let dispatched_ok = publisher_ok(
    &jobs["report-dispatched"],
    "${{ github.event.workflow_run.event == 'workflow_dispatch' && github.event.workflow_run.head_branch == 'main' && (github.event.workflow_run.conclusion == 'failure' || github.event.workflow_run.conclusion == 'timed_out' || github.event.workflow_run.conclusion == 'cancelled') }}",
    &wf_run_env,
    QUINT_NET_PUBLISH_CMD,
  );
  let hourly_ok = jobs["report-hourly"]["needs"] == "watch"
    && publisher_ok(&jobs["report-hourly"], "${{ needs.watch.outputs.report == 'true' }}", &hourly_env, QUINT_NET_PUBLISH_CMD);
  let sweep_ok = publisher_ok(
    &jobs["sweep"],
    "${{ github.event_name == 'schedule' || (github.event.workflow_run.event == 'schedule' || github.event.workflow_run.event == 'workflow_dispatch') && github.event.workflow_run.head_branch == 'main' && github.event.workflow_run.conclusion == 'success' }}",
    &json!({"GH_TOKEN": "${{ github.token }}"}),
    QUINT_NET_SWEEP_CMD,
  );
  if !(watch_ok(&jobs["watch"]) && report_ok && dispatched_ok && hourly_ok && sweep_ok && rehearse_ok(&jobs["rehearse"])) {
    return Err(QUINT_NET_CONTRACT.into());
  }
  Ok(())
}
