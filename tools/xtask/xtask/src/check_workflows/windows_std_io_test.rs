// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};

use super::check;

const COUNT: &str = "exactly one step of the windows job";
const DAILY: &str = "only in the daily PLATFORM_SCHEDULE run";
const SHAPE: &str = "fail unless each named test passed";

fn windows() -> Value {
  let ci: Value = pr_signal_yaml::parse(include_bytes!("../../../../../.github/workflows/ci.yml")).unwrap();
  ci["jobs"]["windows"].clone()
}

fn std_io(job: &mut Value) -> &mut Value {
  let mut steps = job["steps"].as_array_mut().unwrap().iter_mut();
  steps.find(|step| step["run"].as_str().is_some_and(|run| run.contains("std_io_test"))).unwrap()
}

/// The reason why the job is rejected after `change` of its `std_io` step.
fn fault(change: impl FnOnce(&mut Value)) -> String {
  let mut job = windows();
  let before = job.clone();
  change(std_io(&mut job));
  assert_ne!(job, before, "the change changes nothing");
  check(&job).expect_err("the change is rejected")
}

#[test]
fn the_step_of_the_workflow_is_accepted() {
  assert_eq!(check(&windows()), Ok(()));
}

#[test]
fn a_step_that_can_run_outside_the_daily_run_is_rejected() {
  let daily = "github.event_name == 'schedule' && github.event.schedule == '17 3 * * *'";
  for condition in [
    json!(null),
    json!("${{ github.event_name == 'schedule' }}"),
    json!(format!("${{{{ {} }}}}", daily.replace("17 3 ", "17 0,6,9,12,15,18,21 "))),
    json!(format!("${{{{ {daily} || github.event_name == 'pull_request' }}}}")),
    json!(format!("${{{{ {daily} || github.event_name == 'merge_group' }}}}")),
    json!(format!("${{{{ {daily} || inputs.jobs == 'windows' }}}}")),
    json!(format!("${{{{ {daily} || inputs.hourly }}}}")),
  ] {
    let reason = fault(|step| step["if"] = condition.clone());
    assert!(reason.contains(DAILY), "{condition}: {reason}");
  }
}

#[test]
fn the_tests_run_in_one_step() {
  assert!(fault(|step| step["run"] = json!("true")).contains(COUNT), "no step runs them");
  let mut job = windows();
  let unguarded = json!({"run": "cargo test -p fraktor-actor-adaptor-std --test std_io_test"});
  job["steps"].as_array_mut().unwrap().push(unguarded);
  assert!(check(&job).expect_err("a second step runs them").contains(COUNT));
}

#[test]
fn a_step_that_could_hide_a_failure_is_rejected() {
  for (key, value) in [
    ("shell", json!("pwsh")),
    ("shell", json!(null)),
    ("continue-on-error", json!(true)),
    ("timeout-minutes", json!(null)),
    ("timeout-minutes", json!(4)),
    ("env", json!({"RUST_TEST_THREADS": "8"})),
  ] {
    let reason = fault(|step| step[key] = value.clone());
    assert!(reason.contains(SHAPE), "{key} {value}: {reason}");
  }
}

#[test]
fn a_script_that_could_skip_a_test_is_rejected() {
  for (from, to) in [
    ("--exact ", ""),
    ("--test-threads=1 ", ""),
    ("--locked ", ""),
    ("${#tests[@]} passed;", ""),
    ("grep -F", "# grep -F"),
    ("tests=(", "set +e\ntests=("),
    ("tests=(", "tests=(\n)\nskipped=("),
    ("std_io::udp", "std_io::tcp std_io::udp"),
    ("std_io::udp_transport_test::", ""),
  ] {
    let reason = fault(|step| step["run"] = json!(step["run"].as_str().unwrap().replacen(from, to, 1)));
    assert!(reason.contains(SHAPE), "{from:?} -> {to:?}: {reason}");
  }
  let reason = fault(|step| step["run"] = json!(format!("{}true\n", step["run"].as_str().unwrap())));
  assert!(reason.contains(SHAPE), "a last command that succeeds: {reason}");
}
