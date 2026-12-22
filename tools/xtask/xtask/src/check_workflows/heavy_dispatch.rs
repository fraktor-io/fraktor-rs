// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::Path};

use serde_json::{json, Value};
use workflows_domain::{CI_RUN_NAME, QUINT_VERIFY_HOURLY_IF};

use super::Check;

const LEAN_DISPATCH_RUN: &str = r#"runs=$(gh api "repos/$GH_REPO/actions/workflows/lean-verify.yml/runs?branch=main&event=schedule&per_page=10")
candidates=$(jq -r --argjson since "$LAST_SCHEDULE_ID" '.workflow_runs[] | select((.id | type == "number") and (.id > $since or .status != "completed")) | "\(.id)\t\(.status // "")"' <<<"$runs")
while IFS=$'\t' read -r id status; do
  [[ -n "$id" ]] || continue
  jobs=$(gh api "repos/$GH_REPO/actions/runs/$id/jobs?per_page=100")
  if jq -e --arg status "$status" '($status != "completed" and (any(.jobs[]; .name == "Lean proofs") | not)) or any(.jobs[]; .name == "Lean proofs" and .conclusion != "skipped")' <<<"$jobs" >/dev/null; then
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
  if jq -e --arg status "$status" '($status != "completed" and (any(.jobs[]; .name | startswith("Quint Verify (hourly ")) | not)) or any(.jobs[]; ((.name | startswith("Quint Verify (hourly ")) or .name == "Quint Full specs" or (.name | startswith("Quint Verify (Full "))) and .conclusion != "skipped")' <<<"$jobs" >/dev/null; then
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
  if jq -e --arg status "$status" '$status != "completed" or any(.jobs[]; .name != "schedule-gate" and .conclusion != "skipped")' <<<"$jobs" >/dev/null; then
    exit 0
  fi
done <<<"$candidates"
echo "attempted=true" >> "$GITHUB_OUTPUT"
ci=$(gh workflow run ci.yml --ref main -f hourly=true)
printf 'started=true\nci=%s\n' "$ci" | tee -a "$GITHUB_OUTPUT""#;

const CI_KNOWN_JOBS: [&str; 21] = [
  "schedule-gate",
  "pr-ci-jobs",
  "docs-check",
  "merge-group-preflight",
  "merge-group-tests",
  "bug-pr-mbt",
  "ignored-tests",
  "check-tests-workspace",
  "check-tests",
  "check-lints",
  "check-tools",
  "check",
  "fast-gates",
  "quint-parts",
  "quint",
  "no-std-reentry",
  "wasm-browser-runtime",
  "kernel-no-std",
  "id-allocator",
  "execution-host-link-check",
  "windows",
];

const CI_SCHEDULE_GATED_JOBS: [&str; 8] = [
  "check-tests-workspace",
  "check-lints",
  "check-tools",
  "check",
  "fast-gates",
  "quint-parts",
  "no-std-reentry",
  "kernel-no-std",
];

fn needs_contains(job: &Value, required: &str) -> bool {
  match &job["needs"] {
    | Value::String(s) => s == required,
    | Value::Array(items) => items.iter().any(|item| item.as_str() == Some(required)),
    | _ => false,
  }
}

fn check_allowed_keys(context: &str, value: &Value, allowed: &[&str]) -> Check {
  let Some(obj) = value.as_object() else {
    return Err(format!("{context} must be a YAML mapping (#2189)").into());
  };
  for key in obj.keys() {
    if !allowed.contains(&key.as_str()) {
      return Err(format!("{context} must not set unexpected key `{key}` (#2189)").into());
    }
  }
  Ok(())
}

fn schedule_gate_job_ok(workflow: &str, job: &Value, arg: &str, expected_if: &str) -> Check {
  check_allowed_keys(
    &format!("{workflow}: schedule-gate job"),
    job,
    &["name", "if", "runs-on", "timeout-minutes", "permissions", "outputs", "steps"],
  )?;
  if job["if"].as_str().map(str::trim) != Some(expected_if) {
    return Err(format!("{workflow}: schedule-gate job `if` must be `{expected_if}` (#2189)").into());
  }
  let Some(steps) = job["steps"].as_array() else {
    return Err(format!("{workflow}: schedule-gate job is missing or has no steps (#2189)").into());
  };
  if steps.len() != 3 {
    return Err(format!("{workflow}: schedule-gate job must have exactly 3 steps (#2189)").into());
  }
  let expected_run =
    format!("cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- schedule-gate {arg}");
  if job["runs-on"] != "ubuntu-latest" {
    return Err(format!("{workflow}: schedule-gate must run on ubuntu-latest (#2189)").into());
  }
  if job["permissions"] != json!({"actions": "read", "contents": "read"}) {
    return Err(format!("{workflow}: schedule-gate permissions must be actions: read, contents: read (#2189)").into());
  }
  if job["outputs"]["defer"] != "${{ steps.defer.outputs.defer }}" {
    return Err(format!("{workflow}: schedule-gate must expose outputs.defer from steps.defer (#2189)").into());
  }
  if !checkout_and_rust(steps) {
    return Err(
      format!("{workflow}: schedule-gate must use checkout (persist-credentials: false) and workspace-rust (#2189)")
        .into(),
    );
  }
  check_allowed_keys(&format!("{workflow}: schedule-gate checkout step"), &steps[0], &["uses", "with"])?;
  check_allowed_keys(&format!("{workflow}: schedule-gate workspace-rust step"), &steps[1], &["uses"])?;
  let gate_step = &steps[2];
  check_allowed_keys(&format!("{workflow}: schedule-gate defer step"), gate_step, &["name", "id", "env", "run"])?;
  if gate_step["id"] != "defer" {
    return Err(format!("{workflow}: schedule-gate step 3 must have id: defer (#2189)").into());
  }
  if gate_step["env"]["GH_TOKEN"] != "${{ github.token }}" {
    return Err(format!("{workflow}: schedule-gate step must pass GH_TOKEN: ${{{{ github.token }}}} (#2189)").into());
  }
  if gate_step["env"]["GITHUB_EVENT_SCHEDULE"] != "${{ github.event.schedule }}" {
    return Err(
      format!(
        "{workflow}: schedule-gate step must pass GITHUB_EVENT_SCHEDULE: ${{{{ github.event.schedule }}}} (#2189)"
      )
      .into(),
    );
  }
  if gate_step["run"].as_str().map(str::trim) != Some(expected_run.as_str()) {
    return Err(format!("{workflow}: schedule-gate step must run `{expected_run}` (#2189)").into());
  }
  Ok(())
}

fn lean_schedule_gate_in_changes_ok(lean: &Value) -> Check {
  if lean["jobs"].get("schedule-gate").is_some() {
    return Err(
      "lean-verify.yml: schedule-gate must live inside `changes` (not a standalone job) so pull_request runs do not emit an unregistered SKIPPED check (#2189)"
        .into(),
    );
  }
  let changes = &lean["jobs"]["changes"];
  // `concurrency` is checked and rejected by `lean_queue` (`LeanQueueFault::Workflow`, #1558).
  check_allowed_keys(
    "lean-verify.yml: changes job",
    changes,
    &["name", "runs-on", "timeout-minutes", "permissions", "outputs", "steps", "concurrency"],
  )?;
  let Some(steps) = changes["steps"].as_array() else {
    return Err("lean-verify.yml: changes job has no steps (#2189)".into());
  };
  if changes["runs-on"] != "ubuntu-latest" {
    return Err("lean-verify.yml: changes must run on ubuntu-latest (#2189)".into());
  }
  if changes["permissions"] != json!({"actions": "read", "contents": "read"}) {
    return Err("lean-verify.yml: changes permissions must be actions: read, contents: read (#2189)".into());
  }
  if changes["outputs"]["defer_schedule"] != "${{ steps.defer.outputs.defer }}" {
    return Err("lean-verify.yml: changes must expose outputs.defer_schedule from steps.defer (#2189)".into());
  }
  let Some(checkout_step) = steps.iter().find(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")))
  else {
    return Err(
      "lean-verify.yml: changes must run actions/checkout and schedule-only ./.github/actions/workspace-rust (#2189)"
        .into(),
    );
  };
  check_allowed_keys("lean-verify.yml: changes checkout step", checkout_step, &["uses", "with"])?;
  let Some(rust_step) =
    steps.iter().find(|s| s["uses"] == "./.github/actions/workspace-rust" && s["if"] == "github.event_name == 'schedule'")
  else {
    return Err(
      "lean-verify.yml: changes must run actions/checkout and schedule-only ./.github/actions/workspace-rust (#2189)"
        .into(),
    );
  };
  check_allowed_keys("lean-verify.yml: changes workspace-rust step", rust_step, &["uses", "if"])?;
  let Some(defer_step) = steps.iter().find(|s| s["id"] == "defer") else {
    return Err("lean-verify.yml: changes is missing id: defer step (#2189)".into());
  };
  check_allowed_keys("lean-verify.yml: changes defer step", defer_step, &["name", "id", "if", "env", "run"])?;
  if defer_step["if"] != "github.event_name == 'schedule'" {
    return Err("lean-verify.yml: changes defer step must run only on github.event_name == 'schedule' (#2189)".into());
  }
  if defer_step["env"]["GH_TOKEN"] != "${{ github.token }}" {
    return Err("lean-verify.yml: changes defer step must pass GH_TOKEN: ${{ github.token }} (#2189)".into());
  }
  if defer_step["env"]["GITHUB_EVENT_SCHEDULE"] != "${{ github.event.schedule }}" {
    return Err(
      "lean-verify.yml: changes defer step must pass GITHUB_EVENT_SCHEDULE: ${{ github.event.schedule }} (#2189)"
        .into(),
    );
  }
  let expected_run = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- schedule-gate lean";
  if defer_step["run"].as_str().map(str::trim) != Some(expected_run) {
    return Err(format!("lean-verify.yml: changes defer step must run `{expected_run}` (#2189)").into());
  }
  Ok(())
}

pub(super) fn check_schedule_gates_and_job_names(ci: &Value, lean: &Value, quint: &Value) -> Check {
  // 1. Unified schedule-gate contract across ci.yml, lean-verify.yml, and quint-verify.yml.
  schedule_gate_job_ok(
    "ci.yml",
    &ci["jobs"]["schedule-gate"],
    "ci",
    "${{ github.event_name == 'schedule' && github.event.schedule != '17 3 * * *' }}",
  )?;
  lean_schedule_gate_in_changes_ok(lean)?;
  schedule_gate_job_ok(
    "quint-verify.yml",
    &quint["jobs"]["schedule-gate"],
    "quint",
    "github.event_name == 'schedule' && (github.event.schedule == '37 */3 * * 0-5' || github.event.schedule == '37 0,3,6,9,12,15,21 * * 6')",
  )?;

  // 2. Pin the 5 job names matched by heavy_dispatch.rs (#2189 Review B).
  if let Some(custom_name) = ci["jobs"]["schedule-gate"].get("name").and_then(Value::as_str) {
    if custom_name != "schedule-gate" {
      return Err(
        format!(
          "ci.yml: schedule-gate job name `{custom_name}` must remain `schedule-gate` for heavy_dispatch.rs (#2189)"
        )
        .into(),
      );
    }
  }
  if lean["jobs"]["verify"]["name"] != "Lean proofs" {
    return Err("lean-verify.yml: verify job name must remain `Lean proofs` for heavy_dispatch.rs (#2189)".into());
  }
  if !quint["jobs"]["quint-verify-hourly"]["name"].as_str().is_some_and(|n| n.starts_with("Quint Verify (hourly ")) {
    return Err(
      "quint-verify.yml: quint-verify-hourly job name must start with `Quint Verify (hourly ` for heavy_dispatch.rs (#2189)"
        .into(),
    );
  }
  if quint["jobs"]["quint-full-specs"]["name"] != "Quint Full specs" {
    return Err(
      "quint-verify.yml: quint-full-specs job name must remain `Quint Full specs` for heavy_dispatch.rs (#2189)".into(),
    );
  }
  if !quint["jobs"]["quint-verify-full"]["name"].as_str().is_some_and(|n| n.starts_with("Quint Verify (Full ")) {
    return Err(
      "quint-verify.yml: quint-verify-full job name must start with `Quint Verify (Full ` for heavy_dispatch.rs (#2189)"
        .into(),
    );
  }

  // 3. Heavy jobs must obey schedule-gate result == 'success' and defer != 'true'.
  let require_gate_guard = "needs.schedule-gate.result == 'success' && needs.schedule-gate.outputs.defer != 'true'";
  for job_id in CI_SCHEDULE_GATED_JOBS {
    let job = &ci["jobs"][job_id];
    let cond = job["if"].as_str().unwrap_or("");
    if !needs_contains(job, "schedule-gate") || !cond.contains(require_gate_guard) {
      return Err(
        format!("ci.yml: job `{job_id}` must need `schedule-gate` and guard on `{require_gate_guard}` (#2189)").into(),
      );
    }
  }
  let lean_verify = &lean["jobs"]["verify"];
  let lean_if = lean_verify["if"].as_str().unwrap_or("");
  if !needs_contains(lean_verify, "changes")
    || !lean_if.contains("needs.changes.outputs.should_run == 'true'")
    || !lean_if.contains("needs.changes.outputs.defer_schedule != 'true'")
    || lean_if.contains("always()")
    || lean_if.contains("failure()")
  {
    return Err(
      "lean-verify.yml: verify job must need changes and guard on should_run == 'true' and defer_schedule != 'true' without bypassing changes failure (#2189)"
        .into(),
    );
  }
  let quint_hourly = &quint["jobs"]["quint-verify-hourly"];
  let quint_if = quint_hourly["if"].as_str().unwrap_or("");
  if !needs_contains(quint_hourly, "schedule-gate") || !quint_if.contains(require_gate_guard) {
    return Err(
      format!(
        "quint-verify.yml: quint-verify-hourly must need `schedule-gate` and guard on `{require_gate_guard}` (#2189)"
      )
      .into(),
    );
  }

  // 4. Reject unclassified jobs in ci.yml so adding a light scheduled job forces reviewing
  //    heavy_dispatch.rs.
  if let Some(ci_jobs) = ci["jobs"].as_object() {
    for job_id in ci_jobs.keys() {
      if !CI_KNOWN_JOBS.contains(&job_id.as_str()) {
        return Err(
          format!(
            "ci.yml: unclassified job `{job_id}` added; review heavy_dispatch.rs (`is_ci_heavy_job` / `CI_SCHEDULE_GATE_JOB`) and CI_KNOWN_JOBS (#2189)"
          )
          .into(),
        );
      }
    }
  }
  Ok(())
}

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
  has("lean", "${{ !cancelled() && needs.decide.outputs.lean == 'true' }}", "lean_schedule_id", LEAN_DISPATCH_RUN)
    && has(
      "quint",
      "${{ !cancelled() && needs.decide.outputs.quint == 'true' }}",
      "quint_schedule_id",
      QUINT_DISPATCH_RUN,
    )
    && has("ci", "${{ !cancelled() && needs.decide.outputs.ci == 'true' }}", "ci_schedule_id", CI_DISPATCH_RUN)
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
  let lean: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/lean-verify.yml")?)?;
  let quint: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/quint-verify.yml")?)?;
  for (name, doc) in [("lean-verify.yml", &lean), ("quint-verify.yml", &quint)] {
    let inputs = doc["on"]["workflow_dispatch"]["inputs"].as_object();
    let required = inputs.into_iter().flatten().any(|(_, input)| input["required"] == true);
    if doc["on"].get("workflow_dispatch").is_none() || required {
      return Err(format!("{name}: heavy-dispatch.yml cannot dispatch it without inputs (#1349)").into());
    }
    // Quint Verify is dispatched without a spec, and only an empty spec selects the hourly shards.
    if name == "quint-verify.yml" {
      if doc["on"]["workflow_dispatch"]["inputs"]["spec"]["default"] != ""
        || text(&doc["jobs"]["quint-verify-hourly"]["if"]).as_deref() != Some(QUINT_VERIFY_HOURLY_IF)
      {
        return Err(
          "quint-verify.yml: a dispatch without a spec no longer starts the hourly shards, which heavy-dispatch.yml \
           relies on (#1349)"
            .into(),
        );
      }
      if doc["jobs"]["schedule-gate"]["name"] != "Defer scheduled Quint Verify when PR CI is waiting" {
        return Err(
          "quint-verify.yml: schedule-gate job name changed, which heavy-dispatch.yml and xtask heavy-due match (#2173)"
            .into(),
        );
      }
    }
  }
  check_schedule_gates_and_job_names(ci, &lean, &quint)?;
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
