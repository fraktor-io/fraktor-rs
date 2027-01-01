// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::Path};

use serde_json::{json, Value};
use workflows_domain::{CI_RUN_NAME, QUINT_VERIFY_HOURLY_IF};

use super::Check;
use crate::heavy_dispatch::{CI_HEAVY_JOB, LEAN_HEAVY_JOB, QUINT_HEAVY_JOB_PREFIX};

const LEAN_DISPATCH_RUN: &str = r#"runs=$(gh api "repos/$GH_REPO/actions/workflows/lean-verify.yml/runs?branch=main&event=schedule&per_page=10")
candidates=$(jq -r --argjson since "$LAST_SCHEDULE_ID" '.workflow_runs[] | select((.id | type == "number") and (.id > $since or .status != "completed")) | "\(.id)\t\(.status // "")"' <<<"$runs")
while IFS=$'\t' read -r id status; do
  [[ -n "$id" ]] || continue
  jobs=$(gh api "repos/$GH_REPO/actions/runs/$id/jobs?per_page=100")
  if jq -e --arg status "$status" '[.jobs[] | select(.name == "Lean proofs") | .conclusion != "skipped"] | if length == 0 then $status != "completed" else any end' <<<"$jobs" >/dev/null; then
    exit 0
  fi
done <<<"$candidates"
echo "attempted=true" >> "$GITHUB_OUTPUT"
gh workflow run lean-verify.yml --ref main"#;

const QUINT_DISPATCH_RUN: &str = r#"runs=$(gh api "repos/$GH_REPO/actions/workflows/quint-verify.yml/runs?branch=main&event=schedule&per_page=10")
candidates=$(jq -r --argjson since "$LAST_SCHEDULE_ID" '.workflow_runs[] | select((.id | type == "number") and (.id > $since or .status != "completed")) | "\(.id)\t\(.status // "")"' <<<"$runs")
while IFS=$'\t' read -r id status; do
  [[ -n "$id" ]] || continue
  jobs=$(gh api "repos/$GH_REPO/actions/runs/$id/jobs?per_page=100")
  if jq -e --arg status "$status" '[.jobs[] | select(.name | startswith("Quint Verify (hourly ")) | .conclusion != "skipped"] | if length == 0 then $status != "completed" else any end' <<<"$jobs" >/dev/null; then
    exit 0
  fi
done <<<"$candidates"
echo "attempted=true" >> "$GITHUB_OUTPUT"
quint=$(gh workflow run quint-verify.yml --ref main)
printf 'started=true\nquint=%s\n' "$quint" | tee -a "$GITHUB_OUTPUT""#;

const CI_DISPATCH_RUN: &str = r#"runs=$(gh api "repos/$GH_REPO/actions/workflows/ci.yml/runs?branch=main&event=schedule&per_page=10")
candidates=$(jq -r --argjson since "$LAST_SCHEDULE_ID" '.workflow_runs[] | select((.id | type == "number") and (.id > $since or .status != "completed")) | "\(.id)\t\(.status // "")"' <<<"$runs")
while IFS=$'\t' read -r id status; do
  [[ -n "$id" ]] || continue
  jobs=$(gh api "repos/$GH_REPO/actions/runs/$id/jobs?per_page=100")
  if jq -e --arg status "$status" '[.jobs[] | select(.name == "check-lints") | .conclusion != "skipped"] | if length == 0 then $status != "completed" else any end' <<<"$jobs" >/dev/null; then
    exit 0
  fi
done <<<"$candidates"
echo "attempted=true" >> "$GITHUB_OUTPUT"
ci=$(gh workflow run ci.yml --ref main -f hourly=true)
printf 'started=true\nci=%s\n' "$ci" | tee -a "$GITHUB_OUTPUT""#;

fn only_keys(value: &Value, keys: &[&str]) -> bool {
  value.as_object().is_some_and(|map| map.keys().all(|key| keys.contains(&key.as_str())))
}

fn checkout_and_rust(steps: &[Value]) -> bool {
  steps.len() == 3
    && steps[0]["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@"))
    && steps[0]["with"]["persist-credentials"] == false
    && steps[1]["uses"] == "./.github/actions/workspace-rust"
}

fn dispatch_step_ok(step: &Value, id: &str, cond: &str, schedule_output: &str, expected_run: &str) -> bool {
  only_keys(step, &["name", "id", "if", "shell", "env", "run"])
    && step["id"] == id
    && step["if"] == cond
    && step["shell"] == "bash"
    && step["env"]
      == json!({
        "GH_TOKEN": "${{ github.token }}",
        "GH_REPO": "${{ github.repository }}",
        "LAST_SCHEDULE_ID": format!("${{{{ needs.decide.outputs.{schedule_output} }}}}"),
      })
    && step["run"].as_str().map(str::trim) == Some(expected_run)
}

fn dispatch_steps_ok(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  if steps.len() != 3 {
    return false;
  }
  let has = |id, cond, schedule_output, expected_run| {
    steps.iter().any(|step| dispatch_step_ok(step, id, cond, schedule_output, expected_run))
  };
  has(
    "lean",
    "${{ !cancelled() && needs.decide.outputs.lean == 'true' }}",
    "lean_schedule_id",
    LEAN_DISPATCH_RUN,
  ) && has(
    "quint",
    "${{ !cancelled() && needs.decide.outputs.quint == 'true' }}",
    "quint_schedule_id",
    QUINT_DISPATCH_RUN,
  ) && has(
    "ci",
    "${{ !cancelled() && needs.decide.outputs.ci == 'true' }}",
    "ci_schedule_id",
    CI_DISPATCH_RUN,
  )
}

fn notify_job_ok(job: &Value, started_output: &str, url_output: &str) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  steps.len() == 1
    && only_keys(job, &["needs", "if", "runs-on", "timeout-minutes", "permissions", "steps"])
    && only_keys(&steps[0], &["name", "env", "run"])
    && job["needs"] == "dispatch"
    && job["if"] == format!("${{{{ !cancelled() && needs.dispatch.outputs.{started_output} == 'true' }}}}")
    && job["runs-on"] == "ubuntu-latest"
    && job["permissions"] == json!({"actions":"write"})
    && steps[0]["env"]
      == json!({
        "GH_TOKEN": "${{ github.token }}",
        "GH_REPO": "${{ github.repository }}",
        "RUN_URL": format!("${{{{ needs.dispatch.outputs.{url_output} }}}}"),
      })
    && steps[0]["run"] == r#"gh workflow run quint-net.yml --ref main -f run_url="${RUN_URL:?}""#
}

/// The jobs by whose names `heavy-dispatch.yml` and `xtask heavy-due` tell a run that checked main
/// from one whose heavy jobs were deferred.
fn heavy_jobs_named(ci: &Value) -> Check {
  let read = |name: &str| -> Result<Value, Box<dyn std::error::Error>> {
    pr_signal_yaml::parse(&fs::read(Path::new(".github/workflows").join(name))?)
  };
  let (lean, quint) = (read("lean-verify.yml")?, read("quint-verify.yml")?);
  let lints = &ci["jobs"][CI_HEAVY_JOB];
  for (file, job, named) in [
    ("ci.yml", CI_HEAVY_JOB, lints.is_object() && lints.get("name").is_none()),
    ("lean-verify.yml", LEAN_HEAVY_JOB, lean["jobs"]["verify"]["name"] == LEAN_HEAVY_JOB),
    (
      "quint-verify.yml",
      QUINT_HEAVY_JOB_PREFIX,
      quint["jobs"]["quint-verify-hourly"]["name"]
        .as_str()
        .is_some_and(|name| name.starts_with(QUINT_HEAVY_JOB_PREFIX)),
    ),
  ] {
    if !named {
      return Err(
        format!(
          "{file}: the heavy job `{job}` is missing or renamed, which heavy-dispatch.yml and xtask heavy-due match \
           (#2173)"
        )
        .into(),
      );
    }
  }
  Ok(())
}

// heavy-dispatch.yml starts each hourly heavy workflow of main from each completed Main Smoke run,
// since GitHub delivers this repository's cron late and rarely (#1349, #1558). Its triggers,
// shared group, permissions, per-workflow gating, and exact write-token scripts are checked
// structurally; the hourly route itself is pinned by the routing table.
pub(super) fn check(ci: &Value) -> Check {
  let error = || "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)";
  let raw = fs::read(".github/workflows/heavy-dispatch.yml").map_err(|_| error())?;
  let doc: Value = pr_signal_yaml::parse(&raw).map_err(|_| error())?;
  let jobs = doc["jobs"].as_object().ok_or_else(error)?;
  let (decide, dispatch, settle) = (&doc["jobs"]["decide"], &doc["jobs"]["dispatch"], &doc["jobs"]["settle"]);
  // One group with every waiting round kept: a round reads the runs the round before it started.
  if doc["concurrency"] != json!({"group":"heavy-dispatch","queue":"max","cancel-in-progress":false}) {
    return Err(
      "heavy-dispatch.yml: the rounds must share the heavy-dispatch concurrency group with queue: max, or two rounds \
       started seconds apart both start an hourly run (#1349)"
        .into(),
    );
  }
  let decide_steps = decide["steps"].as_array().is_some_and(|steps| {
    checkout_and_rust(steps)
      && steps[2]["id"] == "due"
      && steps[2]["env"]["GH_TOKEN"] == "${{ github.token }}"
      && steps[2]["run"] == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- heavy-due"
  });
  let settle_steps = settle["steps"].as_array().is_some_and(|steps| {
    checkout_and_rust(steps)
      && steps[2]["env"]
        == json!({
          "GH_TOKEN": "${{ github.token }}",
          "ATTEMPTED_CI": "${{ needs.dispatch.outputs.ci_attempted }}",
          "ATTEMPTED_LEAN": "${{ needs.dispatch.outputs.lean_attempted }}",
          "ATTEMPTED_QUINT": "${{ needs.dispatch.outputs.quint_attempted }}",
        })
      && steps[2]["run"] == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- heavy-due settle"
  });
  let pinned = doc["on"]
    == json!({"workflow_run":{"workflows":["Main Smoke"],"types":["completed"],"branches":["main"]},
      "schedule":[{"cron":"11 */3 * * *"}]})
    && doc["permissions"] == json!({})
    && doc.get("env").is_none()
    && doc.get("defaults").is_none()
    && jobs.len() == 5
    && decide["if"] == "${{ github.event_name == 'schedule' || github.event.workflow_run.event == 'push' }}"
    && decide["runs-on"] == "ubuntu-latest"
    && decide["permissions"] == json!({"actions":"read","contents":"read"})
    && decide["outputs"]
      == json!({
        "ci": "${{ steps.due.outputs.ci }}",
        "lean": "${{ steps.due.outputs.lean }}",
        "quint": "${{ steps.due.outputs.quint }}",
        "ci_schedule_id": "${{ steps.due.outputs.ci_schedule_id }}",
        "lean_schedule_id": "${{ steps.due.outputs.lean_schedule_id }}",
        "quint_schedule_id": "${{ steps.due.outputs.quint_schedule_id }}",
      })
    && only_keys(decide, &["if", "runs-on", "timeout-minutes", "permissions", "outputs", "steps"])
    && decide_steps
    && dispatch["needs"] == "decide"
    && dispatch["if"]
      == "${{ needs.decide.outputs.ci == 'true' || needs.decide.outputs.lean == 'true' || needs.decide.outputs.quint == 'true' }}"
    && dispatch["runs-on"] == "ubuntu-latest"
    && dispatch["permissions"] == json!({"actions":"write"})
    && dispatch["outputs"]
      == json!({
        "lean_attempted": "${{ steps.lean.outputs.attempted }}",
        "quint_attempted": "${{ steps.quint.outputs.attempted }}",
        "quint_started": "${{ steps.quint.outputs.started }}",
        "quint": "${{ steps.quint.outputs.quint }}",
        "ci_attempted": "${{ steps.ci.outputs.attempted }}",
        "ci_started": "${{ steps.ci.outputs.started }}",
        "ci": "${{ steps.ci.outputs.ci }}",
      })
    && only_keys(dispatch, &["needs", "if", "runs-on", "timeout-minutes", "permissions", "outputs", "steps"])
    && dispatch_steps_ok(dispatch)
    && notify_job_ok(&doc["jobs"]["notify-quint"], "quint_started", "quint")
    && notify_job_ok(&doc["jobs"]["notify-ci"], "ci_started", "ci")
    && settle["needs"] == "dispatch"
    && settle["if"]
      == "${{ !cancelled() && (needs.dispatch.outputs.ci_attempted == 'true' || needs.dispatch.outputs.lean_attempted == 'true' || needs.dispatch.outputs.quint_attempted == 'true') }}"
    && settle["runs-on"] == "ubuntu-latest"
    && settle["permissions"] == json!({"actions":"read","contents":"read"})
    && only_keys(settle, &["needs", "if", "runs-on", "timeout-minutes", "permissions", "steps"])
    && settle_steps;
  if !pinned {
    return Err(error().into());
  }
  // The decision recognises the hourly run by its name, and the dispatch needs each workflow to
  // accept it.
  let text = |value: &Value| value.as_str().map(|s| s.split_whitespace().collect::<Vec<_>>().join(" "));
  let expected = CI_RUN_NAME.split_whitespace().collect::<Vec<_>>().join(" ");
  if text(&ci["run-name"]).as_deref() != Some(expected.as_str()) {
    return Err("ci.yml: run-name differs from CI_RUN_NAME, which xtask heavy-due reads (#1349)".into());
  }
  let hourly = &ci["on"]["workflow_dispatch"]["inputs"]["hourly"];
  if hourly["type"] != "boolean" || hourly["default"] != false {
    return Err("ci.yml: the hourly dispatch input is missing or not a boolean that defaults to false (#1349)".into());
  }
  for name in ["lean-verify.yml", "quint-verify.yml"] {
    let doc: Value = pr_signal_yaml::parse(&fs::read(Path::new(".github/workflows").join(name))?)?;
    let inputs = doc["on"]["workflow_dispatch"]["inputs"].as_object();
    let required = inputs.into_iter().flatten().any(|(_, input)| input["required"] == true);
    if doc["on"].get("workflow_dispatch").is_none() || required {
      return Err(format!("{name}: heavy-dispatch.yml cannot dispatch it without inputs (#1349)").into());
    }
    // Quint Verify is dispatched without a spec, and only an empty spec selects the hourly shards.
    if name == "quint-verify.yml"
      && (doc["on"]["workflow_dispatch"]["inputs"]["spec"]["default"] != ""
        || text(&doc["jobs"]["quint-verify-hourly"]["if"]).as_deref() != Some(QUINT_VERIFY_HOURLY_IF))
    {
      return Err(
        "quint-verify.yml: a dispatch without a spec no longer starts the hourly shards, which heavy-dispatch.yml \
         relies on (#1349)"
          .into(),
      );
    }
  }
  heavy_jobs_named(ci)?;
  if !Path::new(".github/workflows/quint-net.yml").is_file() {
    return Err("missing quint-net.yml".into());
  }
  let smoke: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/main-smoke.yml")?)?;
  if smoke["name"] != "Main Smoke" {
    return Err("main-smoke.yml: heavy-dispatch.yml starts on a workflow named Main Smoke (#1349)".into());
  }
  Ok(())
}

#[cfg(test)]
#[path = "heavy_dispatch_test.rs"]
mod tests;
