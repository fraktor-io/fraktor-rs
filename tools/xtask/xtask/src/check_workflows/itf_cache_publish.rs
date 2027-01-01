// SPDX-License-Identifier: Apache-2.0
//! itf-cache-publish.yml (#4112): which job holds which secret and which write permission, and that
//! each round trip runs.
use serde_json::{json, Value};
use workflows_domain::contract::LIGHT_RUNNER;

use super::Check;

const GUARD: &str = "github.repository == 'fraktor-io/fraktor-rs' && github.ref == 'refs/heads/main'";
const ENDPOINT: &str = "ITF_CACHE_S3_ENDPOINT";
const XTASK: &str = "tools/xtask/target/debug/xtask itf-cache ";

/// The reviewed contract of one job.
struct Job {
  id:       &'static str,
  /// The whole job without its name, its time limit and its steps.
  frame:    Value,
  /// Every secret that the job reads, in order of their names.
  secrets:  &'static [&'static str],
  /// Every action that the job uses, in order of its steps, without the pinned commit.
  actions:  &'static [&'static str],
  /// What the job runs of `xtask itf-cache`, in order of its steps.
  commands: &'static [&'static str],
}

/// No job has both a write key of the bucket and `contents: write`, and the job with that
/// permission runs no code of the repository.
fn jobs() -> [Job; 5] {
  let read = json!({ "contents": "read" });
  [
    Job {
      id:       "publish-s3",
      frame:    json!({
        "if": GUARD, "runs-on": LIGHT_RUNNER, "environment": "itf-cache-publish", "permissions": read
      }),
      secrets:  &[ENDPOINT, "ITF_CACHE_S3_RW_ACCESS_KEY_ID", "ITF_CACHE_S3_RW_SECRET_ACCESS_KEY"],
      actions:  &["actions/checkout"],
      commands: &["push --snapshot"],
    },
    Job {
      id:       "snapshot",
      frame:    json!({ "if": GUARD, "runs-on": "ubuntu-latest", "permissions": read }),
      secrets:  &[],
      actions:  &["actions/checkout", "actions/upload-artifact"],
      commands: &["push --snapshot-out \"$SNAPSHOT\""],
    },
    Job {
      id:       "publish-mirror",
      frame:    json!({
        "needs": "snapshot",
        "if": GUARD,
        "runs-on": "ubuntu-latest",
        "permissions": { "contents": "write" },
        "concurrency": { "group": "itf-cache-publish-mirror", "queue": "max", "cancel-in-progress": false },
        "env": { "GH_TOKEN": "${{ github.token }}", "RELEASE_TAG": "itf-cache-v1" }
      }),
      secrets:  &[],
      actions:  &["actions/download-artifact"],
      commands: &[],
    },
    Job {
      id:       "round-trip-s3",
      frame:    json!({ "needs": "publish-s3", "if": GUARD, "runs-on": LIGHT_RUNNER, "permissions": read }),
      secrets:  &["ITF_CACHE_S3_ACCESS_KEY_ID", ENDPOINT, "ITF_CACHE_S3_SECRET_ACCESS_KEY"],
      actions:  &["actions/checkout"],
      commands: &[
        "round-trip --mode negative-control --shard 1/1000",
        "round-trip --mode s3-snapshot",
        "round-trip --mode s3-blobs --shard 1/30",
      ],
    },
    Job {
      id:       "round-trip-mirror",
      frame:    json!({
        "needs": "publish-mirror", "if": GUARD, "runs-on": "ubuntu-latest", "permissions": read
      }),
      secrets:  &[],
      actions:  &["actions/checkout"],
      commands: &["round-trip --mode mirror"],
    },
  ]
}

/// The names after `secrets.` in `value`, sorted and without repetition. `check-workflows` already
/// rejects every other way to read a secret.
fn secrets_of(value: &Value) -> Vec<String> {
  let text = value.to_string();
  let name = |rest: &str| rest.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect::<String>();
  let mut names: Vec<String> = text.split("secrets.").skip(1).map(name).collect();
  names.sort();
  names.dedup();
  names
}

fn run_of(step: &Value) -> &str {
  step["run"].as_str().unwrap_or_default()
}

/// The steps that hold a secret come after the one that masks the address, and run only `xtask`.
fn masks_the_address_first(steps: &[Value]) -> bool {
  let mut with_secrets = steps.iter().filter(|step| !secrets_of(step).is_empty());
  let masks = |step: &Value| {
    step["env"] == json!({ "ENDPOINT": format!("${{{{ secrets.{ENDPOINT} }}}}") })
      && run_of(step).contains(r#"printf '::add-mask::%s\n' "$url" "$authority" "$host""#)
  };
  with_secrets.next().is_none_or(masks) && with_secrets.all(|step| run_of(step).starts_with(XTASK))
}

fn check_job(expected: &Job, job: &Value) -> Result<(), &'static str> {
  let steps = job["steps"].as_array().map(Vec::as_slice).unwrap_or_default();
  let mut frame = job.clone();
  if let Some(keys) = frame.as_object_mut() {
    keys.retain(|key, _| !matches!(key.as_str(), "name" | "timeout-minutes" | "steps"));
  }
  if frame != expected.frame {
    return Err("its guard, runner, environment, permissions, needs, or concurrency changed");
  }
  if secrets_of(job) != expected.secrets {
    return Err("it may read only its reviewed secrets");
  }
  let actions = steps.iter().filter_map(|step| step["uses"].as_str());
  if !actions.map(|uses| uses.split('@').next().unwrap_or_default()).eq(expected.actions.iter().copied()) {
    return Err("it may use only its reviewed actions");
  }
  let commands = steps.iter().flat_map(|step| run_of(step).lines()).filter_map(|line| line.trim().strip_prefix(XTASK));
  if !commands.eq(expected.commands.iter().copied()) {
    return Err("its `xtask itf-cache` commands changed");
  }
  if !masks_the_address_first(steps) {
    return Err("it must mask the address of the bucket before any other step gets a secret");
  }
  if steps.iter().any(|step| run_of(step).contains("GITHUB_ENV") || step.get("continue-on-error").is_some()) {
    return Err("no step may write GITHUB_ENV or continue on an error");
  }
  Ok(())
}

/// An existing asset stays, and only the cleanup after an upload deletes old ones.
fn check_mirror(job: &Value) -> Result<(), &'static str> {
  let steps = job["steps"].as_array().map(Vec::as_slice).unwrap_or_default();
  let with = |text: &str| steps.iter().filter(|step| run_of(step).contains(text)).collect::<Vec<_>>();
  if steps.iter().any(|step| ["--clobber", "cargo ", "git "].iter().any(|text| run_of(step).contains(text))) {
    return Err("it may neither replace an asset nor run code of the repository");
  }
  if !matches!(with("gh release create").as_slice(), [step] if run_of(step).contains("--prerelease")) {
    return Err("it must create the release as a prerelease");
  }
  let uploads = with("gh release upload");
  let cleanups: Vec<_> = steps.iter().filter(|step| step["env"].get("KEEP").is_some()).collect();
  let in_order = matches!((uploads.as_slice(), cleanups.as_slice()), ([upload], [cleanup])
    if upload["id"] == "upload"
      && cleanup["if"] == "steps.upload.outputs.release != ''"
      && cleanup["env"]["KEEP"] == "300");
  if !in_order {
    return Err("it must keep the newest 300 snapshots, and delete others only after an upload");
  }
  Ok(())
}

pub(super) fn check(doc: &Value) -> Check {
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
  let known = |key: &String| matches!(key.as_str(), "name" | "on" | "permissions" | "concurrency" | "jobs");
  if doc["on"] != trigger
    || doc["permissions"] != json!({ "contents": "read" })
    || !doc.as_object().is_some_and(|keys| keys.keys().all(known))
  {
    return Err("itf-cache-publish.yml: the triggers, the permissions, or the top-level keys changed (#4112)".into());
  }
  let expected = jobs();
  let found = doc["jobs"].as_object().ok_or("itf-cache-publish.yml: no jobs")?;
  if found.len() != expected.len() {
    return Err("itf-cache-publish.yml: a job is missing or has no reviewed contract (#4112)".into());
  }
  for job in &expected {
    check_job(job, &doc["jobs"][job.id])
      .map_err(|reason| format!("itf-cache-publish.yml: {}: {reason} (#4112)", job.id))?;
  }
  check_mirror(&doc["jobs"]["publish-mirror"])
    .map_err(|reason| format!("itf-cache-publish.yml: publish-mirror: {reason} (#4112)").into())
}
