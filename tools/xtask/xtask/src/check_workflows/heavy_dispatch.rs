// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::Path};

use serde_json::{json, Value};
use workflows_domain::{CI_RUN_NAME, QUINT_VERIFY_HOURLY_IF};

use super::Check;

fn checkout_and_rust(steps: &[Value]) -> bool {
  steps.len() == 3
    && steps[0]["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@"))
    && steps[0]["with"]["persist-credentials"] == false
    && steps[1]["uses"] == "./.github/actions/workspace-rust"
}

fn dispatch_steps_ok(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  if steps.len() != 3 {
    return false;
  }
  let has = |id: &str, cond: &str, cmd: &str, output_marker: &str| {
    steps.iter().any(|step| {
      step["id"] == id
        && step["if"] == cond
        && step["env"]["GH_TOKEN"] == "${{ github.token }}"
        && step["env"]["GH_REPO"] == "${{ github.repository }}"
        && step["run"].as_str().is_some_and(|run| run.contains(cmd) && run.contains(output_marker))
    })
  };
  has(
    "lean",
    "${{ !cancelled() && needs.decide.outputs.lean == 'true' }}",
    "gh workflow run lean-verify.yml --ref main",
    "started=true",
  ) && has(
    "quint",
    "${{ !cancelled() && needs.decide.outputs.quint == 'true' }}",
    "gh workflow run quint-verify.yml --ref main",
    "quint=%s",
  ) && has(
    "ci",
    "${{ !cancelled() && needs.decide.outputs.ci == 'true' }}",
    "gh workflow run ci.yml --ref main -f hourly=true",
    "ci=%s",
  )
}

fn notify_job_ok(job: &Value, started_output: &str, url_output: &str) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  steps.len() == 1
    && job["needs"] == "dispatch"
    && job["if"] == format!("${{{{ !cancelled() && needs.dispatch.outputs.{started_output} == 'true' }}}}")
    && job["runs-on"] == "ubuntu-latest"
    && job["permissions"] == json!({"actions":"write"})
    && steps[0]["env"]["GH_TOKEN"] == "${{ github.token }}"
    && steps[0]["env"]["GH_REPO"] == "${{ github.repository }}"
    && steps[0]["env"]["RUN_URL"] == format!("${{{{ needs.dispatch.outputs.{url_output} }}}}")
    && steps[0]["run"] == r#"gh workflow run quint-net.yml --ref main -f run_url="${RUN_URL:?}""#
}

// heavy-dispatch.yml starts each hourly heavy workflow of main from each completed Main Smoke run,
// since GitHub delivers this repository's cron late and rarely (#1349, #1558). Its triggers,
// shared group, permissions and per-workflow gating are checked structurally; the hourly route
// itself is pinned by the routing table.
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
  let only =
    |job: &Value, keys: &[&str]| job.as_object().is_some_and(|job| job.keys().all(|key| keys.contains(&key.as_str())));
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
          "STARTED_CI": "${{ needs.dispatch.outputs.ci_started }}",
          "STARTED_LEAN": "${{ needs.dispatch.outputs.lean_started }}",
          "STARTED_QUINT": "${{ needs.dispatch.outputs.quint_started }}",
        })
      && steps[2]["run"] == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- heavy-due settle"
  });
  let pinned = doc["on"]
    == json!({"workflow_run":{"workflows":["Main Smoke"],"types":["completed"],"branches":["main"]},
      "schedule":[{"cron":"41 * * * *"}]})
    && doc["permissions"] == json!({})
    && doc.get("env").is_none()
    && doc.get("defaults").is_none()
    && jobs.len() == 5
    && decide["if"] == "${{ github.event_name == 'schedule' || github.event.workflow_run.event == 'push' }}"
    && decide["runs-on"] == "ubuntu-latest"
    && decide["permissions"] == json!({"actions":"read","contents":"read"})
    && decide["outputs"]
      == json!({"ci":"${{ steps.due.outputs.ci }}","lean":"${{ steps.due.outputs.lean }}","quint":"${{ steps.due.outputs.quint }}"})
    && only(decide, &["if", "runs-on", "timeout-minutes", "permissions", "outputs", "steps"])
    && decide_steps
    && dispatch["needs"] == "decide"
    && dispatch["if"]
      == "${{ needs.decide.outputs.ci == 'true' || needs.decide.outputs.lean == 'true' || needs.decide.outputs.quint == 'true' }}"
    && dispatch["runs-on"] == "ubuntu-latest"
    && dispatch["permissions"] == json!({"actions":"write"})
    && dispatch["outputs"]
      == json!({
        "lean_started": "${{ steps.lean.outputs.started }}",
        "quint_started": "${{ steps.quint.outputs.started }}",
        "quint": "${{ steps.quint.outputs.quint }}",
        "ci_started": "${{ steps.ci.outputs.started }}",
        "ci": "${{ steps.ci.outputs.ci }}",
      })
    && only(dispatch, &["needs", "if", "runs-on", "timeout-minutes", "permissions", "outputs", "steps"])
    && dispatch_steps_ok(dispatch)
    && notify_job_ok(&doc["jobs"]["notify-quint"], "quint_started", "quint")
    && notify_job_ok(&doc["jobs"]["notify-ci"], "ci_started", "ci")
    && settle["needs"] == "dispatch"
    && settle["if"]
      == "${{ !cancelled() && (needs.dispatch.outputs.ci_started == 'true' || needs.dispatch.outputs.lean_started == 'true' || needs.dispatch.outputs.quint_started == 'true') }}"
    && settle["runs-on"] == "ubuntu-latest"
    && settle["permissions"] == json!({"actions":"read","contents":"read"})
    && only(settle, &["needs", "if", "runs-on", "timeout-minutes", "permissions", "steps"])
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
  if !Path::new(".github/workflows/quint-net.yml").is_file() {
    return Err("missing quint-net.yml".into());
  }
  let smoke: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/main-smoke.yml")?)?;
  if smoke["name"] != "Main Smoke" {
    return Err("main-smoke.yml: heavy-dispatch.yml starts on a workflow named Main Smoke (#1349)".into());
  }
  Ok(())
}
