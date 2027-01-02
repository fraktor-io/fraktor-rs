// SPDX-License-Identifier: Apache-2.0
//! Reads itf-cache-publish.yml (#4112) for `workflows_domain::itf_cache_publish`, which decides
//! which job may hold which secret and which write permission, and that each round trip runs.
use serde_json::{json, Map, Value};
use workflows_domain::{
  contract::LIGHT_RUNNER,
  itf_cache_publish::{
    classify_action, classify_command, mirror_fault, publish_job_fault, publish_workflow_fault, JobFacts, JobFrame,
    JobNeeds, JobRunner, MirrorFault, MirrorStep, OwnKey, PublishAction, PublishJob, PublishJobFault, PublishStep,
    PublishWorkflow, PublishWorkflowFault, SecretUse, StepText, TokenAccess,
  },
};

use super::{
  itf_cache_fetch::{mirror_call, unnamed},
  Check,
};

const GUARD: &str = "github.repository == 'fraktor-io/fraktor-rs' && github.ref == 'refs/heads/main'";
const XTASK: &str = "tools/xtask/target/debug/xtask itf-cache ";
/// Masks the address in both spellings. A command that is added to it would run before the step
/// with the write keys, so the text counts as a whole.
const MASK: &str = r#"set -euo pipefail
if [[ -z "$ENDPOINT" ]]; then
  echo '::error::The repository secret ITF_CACHE_S3_ENDPOINT is not set' >&2
  exit 1
fi
for url in "$ENDPOINT" "$(tr '[:upper:]' '[:lower:]' <<< "$ENDPOINT")"; do
  authority="${url#*://}"
  authority="${authority%%/*}"
  host="$authority"
  if [[ "$authority" =~ ^(.+):[0-9]+$ ]]; then host="${BASH_REMATCH[1]}"; fi
  printf '::add-mask::%s\n' "$url" "$authority" "$host"
done
"#;

/// The secrets whose names follow `secrets.` in `value`. `check-workflows` already rejects every
/// other way to read one.
fn secrets_of(value: &Value) -> SecretUse {
  let text = value.to_string();
  SecretUse::of(text.split("secrets.").skip(1).map(|rest| {
    let end = rest.find(|c: char| !c.is_ascii_alphanumeric() && c != '_').unwrap_or(rest.len());
    &rest[..end]
  }))
}

fn run_of(step: &Value) -> &str {
  step["run"].as_str().unwrap_or_default()
}

fn steps_of(job: &Value) -> &[Value] {
  job["steps"].as_array().map(Vec::as_slice).unwrap_or_default()
}

fn has_other_key(value: &Value, known: &[&str]) -> bool {
  !value.as_object().is_some_and(|keys| keys.keys().all(|key| known.contains(&key.as_str())))
}

fn own_key(job: &Value, key: &str, reviewed: &Value) -> OwnKey {
  match job.get(key) {
    | None => OwnKey::Absent,
    | Some(value) if value == reviewed => OwnKey::Reviewed,
    | Some(_) => OwnKey::Other,
  }
}

fn needs_of(job: &Value) -> JobNeeds {
  let Some(needs) = job.get("needs") else {
    return JobNeeds::Nothing;
  };
  PublishJob::ALL.into_iter().find(|other| *needs == other.id()).map_or(JobNeeds::Other, JobNeeds::Only)
}

fn frame_of(job: &Value) -> JobFrame {
  let known =
    ["name", "timeout-minutes", "steps", "if", "runs-on", "permissions", "needs", "environment", "concurrency", "env"];
  let runner = &job["runs-on"];
  let token = &job["permissions"];
  JobFrame {
    guarded:     job["if"] == GUARD,
    runner:      if *runner == json!(LIGHT_RUNNER) {
      JobRunner::Light
    } else if runner == "ubuntu-latest" {
      JobRunner::Hosted
    } else {
      JobRunner::Other
    },
    token:       if *token == json!({ "contents": "read" }) {
      TokenAccess::ReadContents
    } else if *token == json!({ "contents": "write" }) {
      TokenAccess::WriteContents
    } else {
      TokenAccess::Other
    },
    needs:       needs_of(job),
    environment: own_key(job, "environment", &json!("itf-cache-publish")),
    concurrency: own_key(
      job,
      "concurrency",
      &json!({ "group": "itf-cache-publish-mirror", "queue": "max", "cancel-in-progress": false }),
    ),
    env:         own_key(job, "env", &json!({ "GH_TOKEN": "${{ github.token }}", "RELEASE_TAG": "itf-cache-v1" })),
    unknown_key: has_other_key(job, &known),
  }
}

/// The `uses` of a step. A call of `itf-cache-fetch` counts only without an input.
fn action_of(step: &Value) -> Option<PublishAction> {
  let uses = step["uses"].as_str()?;
  Some(
    if unnamed(step) == mirror_call() {
      PublishAction::FetchFromMirror
    } else {
      classify_action(uses.split('@').next().unwrap_or_default())
    },
  )
}

/// Compares the whole step, so that a condition, a shell, or a variable that is added makes it
/// another one. The pin of an action may change.
fn text_of(step: &Value) -> StepText {
  let mut step = Value::Object(unnamed(step));
  if let Some(action) = step["uses"].as_str().and_then(|uses| uses.split_once('@')).map(|(action, _)| json!(action)) {
    step["uses"] = action;
  }
  // The name of each variable is the name of its secret.
  let environment = |names: &[&str]| -> Map<String, Value> {
    names.iter().map(|name| ((*name).to_owned(), json!(format!("${{{{ secrets.{name} }}}}")))).collect()
  };
  let snapshot = "${{ runner.temp }}/snapshot";
  let reviewed = [
    (
      StepText::CheckoutTools,
      json!({ "uses": "actions/checkout", "with": {
        "persist-credentials": false,
        "sparse-checkout": "itf-cache\ntools/xtask\ntools/quint-shards-domain\n"
      } }),
    ),
    (StepText::InstallRust, json!({ "run": "rustup toolchain install --no-self-update --profile minimal" })),
    (
      StepText::BuildXtask,
      json!({ "run": "cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask" }),
    ),
    (
      StepText::DownloadSnapshot,
      json!({ "uses": "actions/download-artifact", "with": { "name": "itf-cache-snapshot", "path": snapshot } }),
    ),
    (
      StepText::UnpackSnapshot,
      json!({
        "env": { "SNAPSHOT": snapshot },
        "run": format!("{XTASK}fetch --offline --from-snapshot \"$SNAPSHOT\"")
      }),
    ),
    (
      StepText::MaskAddress,
      json!({ "shell": "bash", "env": { "ENDPOINT": "${{ secrets.ITF_CACHE_S3_ENDPOINT }}" }, "run": MASK }),
    ),
    (
      StepText::PushSnapshot,
      json!({
        "env": environment(&[
          "ITF_CACHE_S3_ENDPOINT",
          "ITF_CACHE_S3_RW_ACCESS_KEY_ID",
          "ITF_CACHE_S3_RW_SECRET_ACCESS_KEY",
        ]),
        "run": format!("{XTASK}push --snapshot")
      }),
    ),
  ];
  reviewed.into_iter().find(|(_, reviewed)| *reviewed == step).map_or(StepText::Other, |(text, _)| text)
}

fn step_of(step: &Value) -> PublishStep {
  let run = run_of(step);
  PublishStep {
    holds_secret:      secrets_of(step) != SecretUse::default(),
    masks_address:     step["env"] == json!({ "ENDPOINT": "${{ secrets.ITF_CACHE_S3_ENDPOINT }}" })
      && run.contains(r#"printf '::add-mask::%s\n' "$url" "$authority" "$host""#),
    runs_xtask:        run.starts_with(XTASK),
    writes_github_env: run.contains("GITHUB_ENV"),
    ignores_failure:   step.get("continue-on-error").is_some(),
    text:              text_of(step),
  }
}

fn mirror_step_of(step: &Value) -> MirrorStep {
  let run = run_of(step);
  let keep = step["env"].get("KEEP");
  MirrorStep {
    replaces_asset:       run.contains("--clobber"),
    runs_repository_code: run.contains("cargo ") || run.contains("git "),
    creates_release:      run.contains("gh release create"),
    prerelease:           run.contains("--prerelease"),
    uploads:              run.contains("gh release upload"),
    reports_upload:       step["id"] == "upload",
    cleans_up:            keep.is_some(),
    waits_for_upload:     step["if"] == "steps.upload.outputs.release != ''",
    // The script computes with the text, in which a leading zero would mean an octal number.
    keeps:                keep
      .and_then(Value::as_str)
      .and_then(|text| text.parse().ok().filter(|count: &u32| count.to_string() == text)),
  }
}

fn job_fault(job: PublishJob, value: &Value) -> Option<PublishJobFault> {
  let steps = steps_of(value);
  let actions: Vec<_> = steps.iter().filter_map(action_of).collect();
  let lines = steps.iter().flat_map(|step| run_of(step).lines());
  let commands: Vec<_> = lines.filter_map(|line| line.trim().strip_prefix(XTASK)).map(classify_command).collect();
  let steps: Vec<_> = steps.iter().map(step_of).collect();
  publish_job_fault(job, JobFacts {
    frame:    frame_of(value),
    secrets:  secrets_of(value),
    actions:  &actions,
    commands: &commands,
    steps:    &steps,
  })
}

fn explain_job(fault: PublishJobFault) -> &'static str {
  match fault {
    | PublishJobFault::Frame => "its guard, runner, environment, permissions, needs, or concurrency changed",
    | PublishJobFault::Secrets => "it may read only its reviewed secrets",
    | PublishJobFault::Actions => "it may use only its reviewed actions",
    | PublishJobFault::Commands => "its `xtask itf-cache` commands changed",
    | PublishJobFault::MaskOrder => "it must mask the address of the bucket before any other step gets a secret",
    | PublishJobFault::UnsafeStep => "no step may write GITHUB_ENV or continue on an error",
    | PublishJobFault::Steps => {
      "a job with the write keys may run only its reviewed steps in their order, and neither npm nor Quint"
    },
  }
}

fn explain_mirror(fault: MirrorFault) -> &'static str {
  match fault {
    | MirrorFault::ForbiddenCommand => "it may neither replace an asset nor run code of the repository",
    | MirrorFault::Prerelease => "it must create the release as a prerelease",
    | MirrorFault::Generations => "it must keep the newest 300 snapshots, and delete others only after an upload",
  }
}

fn workflow_of(doc: &Value, jobs: &Map<String, Value>) -> PublishWorkflow {
  let trigger = json!({
    "push": {
      "branches": ["main"],
      "paths": [
        "itf-cache/manifests/**",
        "package.json",
        "tools/xtask/xtask/src/itf_cache/**",
        "tools/xtask/itf-cache-domain/**",
        ".github/workflows/itf-cache-publish.yml"
      ]
    },
    "workflow_dispatch": null
  });
  PublishWorkflow {
    reviewed_triggers: doc["on"] == trigger,
    read_only:         doc["permissions"] == json!({ "contents": "read" }),
    unknown_key:       has_other_key(doc, &["name", "on", "permissions", "concurrency", "jobs"]),
    missing_job:       PublishJob::ALL.iter().any(|job| !jobs.contains_key(job.id())),
    unknown_job:       jobs.keys().any(|name| PublishJob::ALL.iter().all(|job| job.id() != name)),
  }
}

pub(super) fn check(doc: &Value) -> Check {
  let jobs = doc["jobs"].as_object().ok_or("itf-cache-publish.yml: no jobs")?;
  if let Some(fault) = publish_workflow_fault(workflow_of(doc, jobs)) {
    let reason = match fault {
      | PublishWorkflowFault::TopLevel => "the triggers, the permissions, or the top-level keys changed",
      | PublishWorkflowFault::Jobs => "a job is missing or has no reviewed contract",
    };
    return Err(format!("itf-cache-publish.yml: {reason} (#4112)").into());
  }
  for job in PublishJob::ALL {
    if let Some(fault) = job_fault(job, &jobs[job.id()]) {
      return Err(format!("itf-cache-publish.yml: {}: {} (#4112)", job.id(), explain_job(fault)).into());
    }
  }
  let mirror: Vec<_> = steps_of(&jobs[PublishJob::PublishMirror.id()]).iter().map(mirror_step_of).collect();
  match mirror_fault(&mirror) {
    | Some(fault) => Err(format!("itf-cache-publish.yml: publish-mirror: {} (#4112)", explain_mirror(fault)).into()),
    | None => Ok(()),
  }
}
