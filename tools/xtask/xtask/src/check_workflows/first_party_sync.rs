// SPDX-License-Identifier: Apache-2.0
//! Reads sync-first-party-crates.yml for `workflows_domain::first_party_sync`, which decides who
//! may read the request, the private key, and the token, and in which order the steps stand.
use serde_json::{json, Value};
use workflows_domain::first_party_sync::{sync_workflow_fault, StepRole, SyncFault, SyncFrame, SyncStep};

use super::Check;

pub(super) const FILE: &str = "sync-first-party-crates.yml";
const JOB: &str = "sync";
const CONFIGURED: &str = "${{ steps.config.outputs.configured == 'true' }}";
const CHANGED: &str = "${{ steps.prepare.outputs.changed == 'true' }}";
const APP_ID: &str = "${{ vars.FRAKTOR_RELEASE_SYNC_APP_ID }}";

fn has_other_key(value: &Value, known: &[&str]) -> bool {
  !value.as_object().is_some_and(|map| map.keys().all(|key| known.contains(&key.as_str())))
}

/// The environment of a step that reads the request.
fn request() -> Value {
  json!({
    "SOURCE_REPO": "${{ github.event.client_payload.source_repo || inputs.source_repo }}",
    "VERSION": "${{ github.event.client_payload.version || inputs.version }}",
    "CRATES": "${{ github.event_name == 'workflow_dispatch' && inputs.crates || \
               toJSON(github.event.client_payload.crates) }}",
  })
}

/// Like [`request`], with the App token for `gh` and Git.
fn request_and_token() -> Value {
  let mut env = request();
  env["GH_TOKEN"] = json!("${{ steps.app.outputs.token }}");
  env
}

fn app_token() -> Value {
  json!({
    "app-id": APP_ID,
    // Not the key itself but the expression that reads it.
    "private-key": format!("${{{{ secrets.{} }}}}", "FRAKTOR_RELEASE_SYNC_APP_PRIVATE_KEY"),
    "owner": "${{ github.repository_owner }}",
    "repositories": "${{ github.event.repository.name }}",
    "permission-contents": "write",
    "permission-pull-requests": "write",
  })
}

/// The reviewed step that `step` is in every key but its name and its condition.
fn role_of(step: &Value) -> StepRole {
  if has_other_key(step, &["name", "id", "if", "env", "run", "uses", "with", "continue-on-error"]) {
    return StepRole::Other;
  }
  let (env, with, id) = (&step["env"], &step["with"], step["id"].as_str());
  if !step["run"].is_null() && !(step["uses"].is_null() && with.is_null()) {
    return StepRole::Other;
  }
  if let Some(action) = step["uses"].as_str().and_then(|uses| uses.split_once('@')).map(|(action, _)| action) {
    return match action {
      | "actions/checkout"
        if env.is_null() && *with == json!({ "ref": "refs/heads/main", "persist-credentials": false }) =>
      {
        StepRole::Checkout
      },
      | "actions/create-github-app-token" if id == Some("app") && env.is_null() && *with == app_token() => {
        StepRole::MintToken
      },
      | _ => StepRole::Other,
    };
  }
  let run = step["run"].as_str().unwrap_or_default();
  match run.trim() {
    | "rustup toolchain install --no-self-update --profile minimal" if env.is_null() => StepRole::InstallRust,
    | "cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask" if env.is_null() => {
      StepRole::BuildXtask
    },
    | "tools/xtask/target/debug/xtask sync-first-party-crates prepare" if id == Some("prepare") && *env == request() => {
      StepRole::Prepare
    },
    | "tools/xtask/target/debug/xtask sync-first-party-crates propose" if *env == request_and_token() => {
      StepRole::Propose
    },
    | _ if id == Some("config") && *env == json!({ "APP_ID": APP_ID }) && looks_for_the_app(run) => {
      StepRole::CheckConfiguration
    },
    | _ => StepRole::Other,
  }
}

/// The script passes the variable on only when it is set, and warns otherwise.
fn looks_for_the_app(run: &str) -> bool {
  let lines: Vec<_> = run.lines().map(str::trim).filter(|line| !line.is_empty()).collect();
  matches!(
    lines[..],
    ["if [ -n \"$APP_ID\" ]; then", "echo \"configured=true\" >> \"$GITHUB_OUTPUT\"", "else", warning, "fi"]
      if warning.starts_with("echo \"::warning::")
        && warning.ends_with('"')
        && warning.matches('"').count() == 2
        && !warning.contains(['$', '`'])
  )
}

fn condition_of(role: StepRole) -> Option<&'static str> {
  match role {
    | StepRole::CheckConfiguration | StepRole::Other => None,
    | StepRole::Checkout | StepRole::InstallRust | StepRole::BuildXtask | StepRole::Prepare => Some(CONFIGURED),
    | StepRole::MintToken | StepRole::Propose => Some(CHANGED),
  }
}

fn step_of(step: &Value) -> SyncStep {
  let role = role_of(step);
  let text = step.to_string();
  let names = |parts: &[&str]| parts.iter().any(|part| text.contains(part));
  SyncStep {
    role,
    reads_request: names(&["client_payload", "inputs.", "toJSON(inputs", "toJSON(github"]),
    reads_secret: names(&["secrets."]),
    reads_token: names(&["steps.app", "toJSON(steps"]),
    expands_in_script: step["run"].as_str().is_some_and(|run| run.contains("${{")),
    ignores_failure: step.get("continue-on-error").is_some(),
    // A step without a role is refused for that, whatever its condition is.
    reviewed_condition: role == StepRole::Other || step["if"].as_str() == condition_of(role),
  }
}

fn frame_of(doc: &Value) -> SyncFrame {
  let (on, job) = (&doc["on"], &doc["jobs"][JOB]);
  let by_hand = &on["workflow_dispatch"];
  let inputs = by_hand["inputs"].as_object().is_some_and(|inputs| {
    inputs.len() == 3 && ["source_repo", "version", "crates"].iter().all(|name| inputs.contains_key(*name))
  });
  SyncFrame {
    reviewed_triggers: on["repository_dispatch"] == json!({ "types": ["first-party-crate-released"] })
      && inputs
      && !has_other_key(by_hand, &["inputs"])
      && !has_other_key(on, &["repository_dispatch", "workflow_dispatch"]),
    no_permissions:    doc["permissions"] == json!({}),
    reviewed_group:    doc["concurrency"]
      == json!({
        "group": "sync-first-party-crates-${{ github.event.client_payload.source_repo || inputs.source_repo || 'manual' }}",
        "cancel-in-progress": false,
      }),
    only_job:          doc["jobs"].as_object().is_some_and(|jobs| jobs.len() == 1 && jobs.contains_key(JOB)),
    guarded:           job["if"] == "github.repository == 'fraktor-io/fraktor-rs' && github.ref == 'refs/heads/main'",
    hosted:            job["runs-on"] == "ubuntu-latest",
    reads_contents:    job["permissions"] == json!({ "contents": "read" }),
    unknown_key:       has_other_key(doc, &["name", "on", "permissions", "concurrency", "jobs"])
      || job.is_object() && has_other_key(job, &["name", "if", "runs-on", "timeout-minutes", "permissions", "steps"]),
  }
}

fn explain(fault: SyncFault) -> &'static str {
  match fault {
    | SyncFault::Workflow => "the triggers, the permissions, the concurrency group, or the keys changed",
    | SyncFault::Job => "its only job must be `sync`, on ubuntu-latest, for main alone, with contents: read alone",
    | SyncFault::ExpansionInScript => "a script must take every value from `env` and hold no expression",
    | SyncFault::RequestOutsideItsSteps => "only `prepare` and `propose`, which check the request, may read it",
    | SyncFault::SecretOutsideMint => "only the step that creates the App token may read a secret",
    | SyncFault::TokenOutsidePropose => "only `propose` may read the App token",
    | SyncFault::IgnoredFailure => "no step may continue on an error",
    | SyncFault::Condition => "the condition of a step changed",
    | SyncFault::Steps => "it may run only its reviewed steps in their order",
  }
}

pub(super) fn check(doc: &Value) -> Check {
  let steps: Vec<_> = doc["jobs"][JOB]["steps"].as_array().into_iter().flatten().map(step_of).collect();
  match sync_workflow_fault(frame_of(doc), &steps) {
    | Some(fault) => Err(format!("{FILE}: {}", explain(fault)).into()),
    | None => Ok(()),
  }
}
