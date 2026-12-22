// SPDX-License-Identifier: Apache-2.0
//! Time limits of `.github/workflows/draft-ready.yml` (#2249).

use serde_json::Value;

/// Longest job limit in minutes. A run holds the `draft-ready` concurrency group until its job ends.
const MAX_JOB_MINUTES: u64 = 6;

/// Step keys that start steps together, leave one running, or wait for or cancel one. The limit
/// written beside such a key does not show that every step it starts has its own limit.
const CONCURRENT_STEP_KEYS: [&str; 5] = ["parallel", "background", "wait", "wait-all", "cancel"];

fn minutes(node: &Value, max: u64) -> Option<u64> {
  node["timeout-minutes"].as_u64().filter(|minutes| (1..=max).contains(minutes))
}

/// Requires `promote` to be the only job, because jobs chained with `needs` add up their limits
/// while the run holds the group. Requires a limit on the job and on every step. A step limit must
/// be below the job limit, because otherwise the job limit always ends the step first.
pub(super) fn time_limits(doc: &Value) -> Result<(), String> {
  let job = doc["jobs"]
    .as_object()
    .filter(|jobs| jobs.len() == 1)
    .and_then(|jobs| jobs.get("promote"))
    .ok_or("draft-ready.yml: promote must be the only job (#2249)")?;
  let job_minutes = minutes(job, MAX_JOB_MINUTES)
    .ok_or_else(|| format!("draft-ready.yml: job promote needs timeout-minutes from 1 to {MAX_JOB_MINUTES} (#2249)"))?;
  let steps = job["steps"].as_array().ok_or("draft-ready.yml: job promote has no steps (#2249)")?;
  let max = job_minutes - 1;
  for (index, step) in steps.iter().enumerate() {
    if let Some(key) = CONCURRENT_STEP_KEYS.iter().find(|key| step.get(**key).is_some()) {
      return Err(format!("draft-ready.yml: job promote step {} must not use {key} (#2249)", index + 1));
    }
    if minutes(step, max).is_none() {
      let label = ["name", "id", "uses", "run"].iter().find_map(|key| step[*key].as_str()).unwrap_or("unnamed");
      return Err(format!(
        "draft-ready.yml: job promote step {} ({label}) needs timeout-minutes from 1 to {max} (#2249)",
        index + 1
      ));
    }
  }
  Ok(())
}
