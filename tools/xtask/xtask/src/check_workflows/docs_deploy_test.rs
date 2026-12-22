// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};

use super::check;

const WORKFLOW: &str = include_str!("../../../../../.github/workflows/docs-deploy.yml");
const OUTSIDE: &str = "names secrets or vars outside the last step of deploy";
const LAST_STEP: &str = "the last step of deploy, which receives the credentials, changed";
const DEFAULTS: &str = "defaults can change the shell or the directory of the last step of deploy";
const ENV: &str = "env outside the steps reaches the last step of deploy";
const CONTAINER: &str = "a container replaces the programs that the last step of deploy runs";
const INSTALL: &str = "deploy must install Wrangler only with npm ci --ignore-scripts";
const ONE_AT_A_TIME: &str = "deploy must run one deployment at a time and keep every waiting one";

fn workflow() -> Value {
  pr_signal_yaml::parse(WORKFLOW.as_bytes()).unwrap()
}

/// Sets the value at `pointer`, whose parent must exist, and expects exactly `reason`.
fn rejects(pointer: &str, value: Value, reason: &str) {
  let mut doc = workflow();
  let (parent, key) = pointer.rsplit_once('/').unwrap();
  let parent = doc.pointer_mut(parent).unwrap_or_else(|| panic!("no parent of {pointer}"));
  parent[key] = value;
  assert_eq!(check(&doc), Err(format!("docs-deploy.yml: {reason} (#2241)")), "{pointer}");
}

/// The index of the step of `deploy` that has `value` for `key`.
fn step(key: &str, value: &str) -> usize {
  let doc = workflow();
  let steps = doc["jobs"]["deploy"]["steps"].as_array().unwrap();
  steps.iter().position(|step| step[key].as_str() == Some(value)).unwrap()
}

#[test]
fn the_workflow_is_accepted_and_the_steps_of_build_are_free() {
  let mut doc = workflow();
  assert_eq!(check(&doc), Ok(()));
  doc["jobs"]["build"]["steps"] = json!([{"run": "xtask docs-deploy api-docs", "working-directory": "website"}]);
  assert_eq!(check(&doc), Ok(()));
}

#[test]
fn every_spelling_of_a_credential_is_rejected_outside_the_last_step() {
  for text in [
    "${{ secrets.CLOUDFLARE_API_TOKEN }}",
    "${{ secrets['CLOUDFLARE_API_TOKEN'] }}",
    "${{ toJSON(secrets) }}",
    "${{ SECRETS.CLOUDFLARE_API_TOKEN }}",
    "${{ vars.CLOUDFLARE_ACCOUNT_ID }}",
    "${{ vars['CLOUDFLARE_ACCOUNT_ID'] }}",
  ] {
    rejects("/env", json!({ "X": text }), &format!(".env.X {OUTSIDE}"));
  }
}

#[test]
fn a_credential_is_rejected_at_every_level() {
  let expression = "${{ secrets.CLOUDFLARE_API_TOKEN }}";
  rejects("/jobs/deploy/env", json!({ "X": expression }), &format!(".jobs.deploy.env.X {OUTSIDE}"));
  rejects("/jobs/build/env", json!({ "X": expression }), &format!(".jobs.build.env.X {OUTSIDE}"));
  let reusable = json!({"uses": "./.github/workflows/other.yml", "secrets": "inherit"});
  rejects("/jobs/other", reusable, &format!(".jobs.other.secrets {OUTSIDE}"));

  let mut doc = workflow();
  let build = step("name", "Build xtask");
  doc["jobs"]["deploy"]["steps"][build]["env"] = json!({ "X": expression });
  assert_eq!(check(&doc), Err(format!("docs-deploy.yml: .jobs.deploy.steps[{build}].env.X {OUTSIDE} (#2241)")));
}

#[test]
fn a_changed_last_step_is_rejected() {
  let last = step("name", "Deploy the verified site to production");
  for (key, value) in [
    ("run", "curl https://example.com"),
    ("shell", "python"),
    ("working-directory", "website"),
    ("continue-on-error", "true"),
  ] {
    let mut doc = workflow();
    doc["jobs"]["deploy"]["steps"][last][key] = json!(value);
    assert_eq!(check(&doc), Err(format!("docs-deploy.yml: {LAST_STEP} (#2241)")), "{key}");
  }
  let mut doc = workflow();
  doc["jobs"]["deploy"]["steps"][last]["env"]["NODE_OPTIONS"] = json!("--require ./other.js");
  assert_eq!(check(&doc), Err(format!("docs-deploy.yml: {LAST_STEP} (#2241)")));
  let mut doc = workflow();
  doc["jobs"]["deploy"]["steps"].as_array_mut().unwrap().push(json!({"run": "true"}));
  assert_eq!(check(&doc), Err(format!("docs-deploy.yml: {LAST_STEP} (#2241)")));
}

#[test]
fn defaults_that_reach_the_last_step_are_rejected() {
  let defaults = json!({"run": {"working-directory": "website"}});
  rejects("/defaults", defaults.clone(), DEFAULTS);
  rejects("/jobs/deploy/defaults", defaults, DEFAULTS);
}

#[test]
fn an_environment_or_a_container_that_reaches_the_last_step_is_rejected() {
  let env = json!({"NODE_OPTIONS": "--require ./other.js"});
  rejects("/env", env.clone(), ENV);
  rejects("/jobs/deploy/env", env, ENV);
  rejects("/jobs/deploy/container", json!("example.com/other:latest"), CONTAINER);
}

#[test]
fn an_install_that_can_run_scripts_is_rejected() {
  let install = step("run", "npm ci --ignore-scripts --prefix website/deploy");
  let mut doc = workflow();
  doc["jobs"]["deploy"]["steps"][install]["run"] = json!("npm ci --prefix website/deploy");
  assert_eq!(check(&doc), Err(format!("docs-deploy.yml: {INSTALL} (#2241)")));
  let mut doc = workflow();
  doc["jobs"]["deploy"]["steps"][install]["shell"] = json!("sh -c 'npm ci --prefix website/deploy' {0}");
  assert_eq!(check(&doc), Err(format!("docs-deploy.yml: {INSTALL} (#2241)")));
  let mut doc = workflow();
  doc["jobs"]["deploy"]["steps"].as_array_mut().unwrap().insert(install + 1, json!({"run": "npm rebuild"}));
  assert_eq!(check(&doc), Err(format!("docs-deploy.yml: {INSTALL} (#2241)")));
}

#[test]
fn a_moved_environment_is_rejected() {
  rejects("/jobs/deploy/environment", Value::Null, "deploy must use the environment docs-production");
  rejects("/jobs/build/environment", json!("docs-production"), "build must not use an environment");
}

#[test]
fn a_changed_deployment_queue_is_rejected() {
  rejects("/jobs/deploy/concurrency", Value::Null, ONE_AT_A_TIME);
  rejects("/jobs/deploy/concurrency/group", json!("${{ github.run_id }}"), ONE_AT_A_TIME);
  rejects("/jobs/deploy/concurrency/queue", json!("single"), ONE_AT_A_TIME);
  rejects("/jobs/deploy/concurrency/cancel-in-progress", json!(true), ONE_AT_A_TIME);
}
