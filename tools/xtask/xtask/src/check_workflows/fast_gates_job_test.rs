// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};

use super::{aislop_structural, gates_structural};

fn jobs() -> (Value, Value) {
  let ci: Value = pr_signal_yaml::parse(include_bytes!("../../../../../.github/workflows/ci.yml")).unwrap();
  (ci["jobs"]["fast-gates"].clone(), ci["jobs"]["fast-gates-aislop"].clone())
}

#[test]
fn each_step_of_both_jobs_is_needed() {
  let (gates, aislop) = jobs();
  assert!(gates_structural(&gates) && aislop_structural(&gates, &aislop));
  for index in 0..gates["steps"].as_array().unwrap().len() {
    let mut job = gates.clone();
    let step = job["steps"].as_array_mut().unwrap().remove(index);
    assert!(!gates_structural(&job), "fast-gates passed without {step}");
  }
  for index in 0..aislop["steps"].as_array().unwrap().len() {
    let mut job = aislop.clone();
    let step = job["steps"].as_array_mut().unwrap().remove(index);
    assert!(!aislop_structural(&gates, &job), "fast-gates-aislop passed without {step}");
  }
}

#[test]
fn a_step_that_can_be_skipped_or_ignored_is_rejected() {
  let (gates, aislop) = jobs();
  for (key, value) in [("if", json!("false")), ("continue-on-error", json!(true))] {
    let mut job = gates.clone();
    job["steps"].as_array_mut().unwrap().last_mut().unwrap()[key] = value.clone();
    assert!(!gates_structural(&job), "fast-gates passed with {key}");
    for name in ["Dependency licenses (#2675)", "Release order in Quint", "check:aislop"] {
      let mut job = aislop.clone();
      job["steps"].as_array_mut().unwrap().iter_mut().find(|step| step["name"] == name).unwrap()[key] = value.clone();
      assert!(!aislop_structural(&gates, &job), "{name} passed with {key}");
    }
  }
}

#[test]
fn the_pekko_source_step_never_runs_npm_ci() {
  let (gates, _) = jobs();
  for env in [json!({}), json!({"PEKKO_SOURCE_SKIP_NPM": "0"})] {
    let mut job = gates.clone();
    job["steps"].as_array_mut().unwrap().iter_mut().find(|step| step["name"] == "Pekko source").unwrap()["env"] =
      env.clone();
    assert!(!gates_structural(&job), "fast-gates passed with env {env}");
  }
}

#[test]
fn the_second_job_starts_when_the_gates_start() {
  let (gates, aislop) = jobs();
  for key in ["needs", "if", "runs-on", "permissions", "timeout-minutes"] {
    let mut job = aislop.clone();
    job[key] = json!("other");
    assert!(!aislop_structural(&gates, &job), "fast-gates-aislop passed with its own {key}");
  }
}
