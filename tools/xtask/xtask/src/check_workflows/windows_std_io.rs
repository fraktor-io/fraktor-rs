// SPDX-License-Identifier: Apache-2.0
//! Structural contract for the `std_io` tests of the `windows` job in `ci.yml` (#1983, #3861).
//!
//! The job runs for every pull request, but these tests run only in `PLATFORM_SCHEDULE` (#1217).
use serde_json::Value;
use workflows_domain::PLATFORM_SCHEDULE;

#[cfg(test)]
#[path = "windows_std_io_test.rs"]
mod tests;

const KEYS: [&str; 5] = ["name", "if", "timeout-minutes", "shell", "run"];
/// A selector that is never woken needs 230 seconds or more for the tests, and still passes them.
const LONGEST_MINUTES: u64 = 3;
const TEST: &str = r#"cargo test --locked -p fraktor-actor-adaptor-std --test std_io_test -- --exact --test-threads=1 "${tests[@]}" | tee "${RUNNER_TEMP}/std_io_test.log""#;
/// `cargo test` succeeds for a name that no test has, so the number of passed tests decides.
const COUNT: &str = r#"grep -F "test result: ok. ${#tests[@]} passed;" "${RUNNER_TEMP}/std_io_test.log""#;

/// Requires one step of the `windows` job to run the `std_io` tests, only in the daily run.
pub(super) fn check(job: &Value) -> Result<(), String> {
  let mut steps = job["steps"].as_array().into_iter().flatten().filter(|step| step.to_string().contains("std_io"));
  let (Some(step), None) = (steps.next(), steps.next()) else {
    return Err("ci.yml: exactly one step of the windows job must run the std_io tests (#3861)".into());
  };
  let daily = format!("${{{{ github.event_name == 'schedule' && github.event.schedule == '{PLATFORM_SCHEDULE}' }}}}");
  if step["if"] != daily {
    return Err("ci.yml: the std_io tests on Windows must run only in the daily PLATFORM_SCHEDULE run (#1217)".into());
  }
  let has_reviewed_keys = step.as_object().is_some_and(|keys| keys.keys().all(|key| KEYS.contains(&key.as_str())));
  let is_bounded = step["timeout-minutes"].as_u64().is_some_and(|minutes| (1..=LONGEST_MINUTES).contains(&minutes));
  if !has_reviewed_keys || !is_bounded || step["shell"] != "bash" || !step["run"].as_str().is_some_and(counts_tests) {
    return Err(format!(
      "ci.yml: the std_io tests on Windows must run in Bash, one at a time, within {LONGEST_MINUTES} minutes, and \
       fail unless each named test passed (#1034, #3861)"
    ));
  }
  Ok(())
}

/// Whether `run` names tests of `std_io_test`, runs them and counts them, and does nothing else.
fn counts_tests(run: &str) -> bool {
  let mut lines = run.lines().map(str::trim).filter(|line| !line.is_empty() && !line.starts_with('#'));
  let opens = lines.next() == Some("tests=(");
  let names: Vec<_> = lines.by_ref().take_while(|line| *line != ")").collect();
  let is_name = |name: &&str| name.starts_with("std_io::") && !name.contains(char::is_whitespace);
  opens && !names.is_empty() && names.iter().all(is_name) && lines.eq([TEST, COUNT])
}
