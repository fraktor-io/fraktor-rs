// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
use std::{collections::BTreeSet, error::Error, fs, path::Path};
use workflows_domain::contract::{CI_SUCCESS_TAG_IF, CI_SUCCESS_TAG_JOB, CI_SUCCESS_TAG_NAME};

type Check = Result<(), Box<dyn Error>>;

const CI_SUCCESS_CONTRACT: &str =
  "ci-success.yml: the reviewed CI Success trigger, trusted-build, App token or publish contract changed (#1269)";

pub(super) fn check_tag(name: &str, doc: &Value) -> Check {
  let error = || format!("{name}: the reviewed {CI_SUCCESS_TAG_JOB} job contract changed (#1269)");
  let job = &doc["jobs"][CI_SUCCESS_TAG_JOB];
  if job["name"] != CI_SUCCESS_TAG_NAME
    || job["if"] != CI_SUCCESS_TAG_IF
    || job["runs-on"] != "ubuntu-latest"
    || job["permissions"] != json!({})
    || job.get("needs").is_some()
    || job["steps"] != json!([{"run": "true"}])
  {
    return Err(error().into());
  }
  Ok(())
}

pub(super) fn check_workflow(doc: &Value) -> Check {
  let error = || CI_SUCCESS_CONTRACT;
  let workflow_name = |file: &str| -> Result<String, Box<dyn Error>> {
    let parsed: Value = pr_signal_yaml::parse(&fs::read(Path::new(".github/workflows").join(file))?)?;
    Ok(parsed["name"].as_str().ok_or_else(error)?.to_owned())
  };
  let watched = [
    workflow_name("main-pr-ci.yml")?,
    workflow_name("lean-verify.yml")?,
    workflow_name("pr-readiness-tests.yml")?,
    workflow_name("pr-review-signal.yml")?,
  ];
  let jobs = doc["jobs"].as_object().ok_or_else(error)?;
  let names: BTreeSet<&str> = jobs.keys().map(String::as_str).collect();
  let expected_names: BTreeSet<&str> = ["trusted-build", "publish"].into_iter().collect();
  let trusted = &doc["jobs"]["trusted-build"];
  let publish = &doc["jobs"]["publish"];
  let trusted_steps = trusted["steps"].as_array().ok_or_else(error)?;
  let publish_steps = publish["steps"].as_array().ok_or_else(error)?;
  let has_checkout = trusted_steps
    .iter()
    .chain(publish_steps.iter())
    .any(|step| step["uses"].as_str().is_some_and(|uses| uses.starts_with("actions/checkout@")));
  let readiness: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/pr-readiness.yml")?)?;
  let expected_tar = readiness["jobs"]["trusted-build"]["steps"]
    .as_array()
    .and_then(|steps| steps.iter().find(|s| s["run"].as_str().is_some_and(|r| r.starts_with("tar "))))
    .ok_or_else(error)?;
  let tar_matches = trusted_steps.iter().any(|s| s == expected_tar);
  let builds_binary = trusted_steps
    .iter()
    .any(|s| s["run"] == "cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin pr-readiness");
  let app_step = publish_steps
    .iter()
    .find(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/create-github-app-token@")))
    .ok_or_else(error)?;
  let app_with = &app_step["with"];
  let last = publish_steps.last().ok_or_else(error)?;
  let group = doc["concurrency"]["group"].as_str().unwrap_or_default();
  if doc["on"] != json!({"workflow_run": {"workflows": watched, "types": ["completed"]}})
    || doc["permissions"] != json!({})
    || doc["concurrency"]["cancel-in-progress"] != false
    || !group.contains("github.run_id")
    || names != expected_names
    || has_checkout
    || trusted["runs-on"] != "ubuntu-latest"
    || trusted["permissions"] != json!({"contents": "read"})
    || !tar_matches
    || !builds_binary
    || publish["runs-on"] != "ubuntu-latest"
    || publish["needs"] != "trusted-build"
    || publish["permissions"] != json!({})
    || !publish_steps.iter().any(|s| s["run"] == "echo \"$DIGEST  $BINARY\" | sha256sum --check --strict -")
    || app_step["id"] != "app"
    || app_with["app-id"] != "${{ vars.MERGE_LINE_APP_ID }}"
    || app_with["private-key"] != "${{ secrets.MERGE_LINE_APP_PRIVATE_KEY }}"
    || app_with["permission-contents"] != "read"
    || app_with["permission-pull-requests"] != "read"
    || app_with["permission-checks"] != "read"
    || app_with["permission-actions"] != "read"
    || app_with["permission-statuses"] != "write"
    || last["run"] != "\"./$BINARY\" ci-success"
    || last["env"]["GH_TOKEN"] != "${{ steps.app.outputs.token }}"
  {
    return Err(error().into());
  }
  Ok(())
}
