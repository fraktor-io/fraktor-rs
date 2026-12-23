// SPDX-License-Identifier: Apache-2.0
use std::error::Error;

use serde_json::Value;
use workflows_domain::publisher_queue::{
  publisher_queue_fault, Publisher, PublisherQueue, PublisherQueueFault, PUBLISHERS,
};

/// Checks how a status publisher queues its runs. Any other workflow must stay out of the
/// publishers' groups.
pub(super) fn check(name: &str, doc: &Value) -> Result<(), Box<dyn Error>> {
  match PUBLISHERS.iter().find(|publisher| publisher.file == name) {
    | Some(publisher) => check_publisher(publisher, doc),
    | None => check_other(name, doc),
  }
}

fn group_of(block: &Value) -> String {
  let group = if block.is_string() { block } else { &block["group"] };
  group.as_str().unwrap_or_default().split_whitespace().collect::<Vec<_>>().join(" ")
}

// The literal name decides. An expression that builds the same name is not evaluated.
fn check_other(name: &str, doc: &Value) -> Result<(), Box<dyn Error>> {
  let jobs = doc["jobs"].as_object().into_iter().flat_map(|jobs| jobs.values());
  for block in jobs.map(|job| &job["concurrency"]).chain([&doc["concurrency"]]) {
    // GitHub ignores the case of a group name.
    let group = group_of(block).to_ascii_lowercase();
    if let Some(taken) = PUBLISHERS.iter().find(|p| group == p.group || group.contains(&format!("'{}'", p.group))) {
      return Err(
        format!(
          "{name}: the concurrency group {} belongs to {}, whose waiting run it would replace (#2510)",
          taken.group, taken.file
        )
        .into(),
      );
    }
  }
  Ok(())
}

fn check_publisher(publisher: &Publisher, doc: &Value) -> Result<(), Box<dyn Error>> {
  let Publisher { file, group, own, conditions, limits } = publisher;
  let block = &doc["concurrency"];
  let jobs = doc["jobs"].as_object().ok_or_else(|| format!("{file}: no jobs"))?;
  let text = group_of(block);
  let (clauses, shared) = match text.strip_prefix("${{").and_then(|rest| rest.strip_suffix("}}")) {
    | Some(inner) => (inner.split("||").map(str::trim).collect(), format!("'{group}'")),
    | None => (vec![text.as_str()], (*group).to_owned()),
  };
  let (last, before) = clauses.split_last().ok_or_else(|| format!("{file}: no concurrency group"))?;
  // `queue: max` or any other key changes how waiting runs are kept.
  let one_waiting =
    block.as_object().is_some_and(|b| b.keys().all(|key| key == "group" || key == "cancel-in-progress"));
  let hides = |part: &Value| part.get("continue-on-error").is_some();
  let reviewed_if = |id: &str, job: &Value| {
    job.get("if").is_none_or(|found| conditions.iter().any(|(name, expected)| *name == id && found == expected))
  };
  let fault = publisher_queue_fault(&PublisherQueue {
    one_queue:    *last == shared
      && before.iter().all(|clause| own.contains(clause) || clause.ends_with(&shared))
      && one_waiting
      && jobs.values().all(|job| job.get("concurrency").is_none()),
    keeps_own:    before == *own,
    keeps_active: block["cancel-in-progress"] == false,
    never_silent: jobs.iter().all(|(id, job)| {
      reviewed_if(id, job)
        && !hides(job)
        && !job["steps"].as_array().is_some_and(|s| s.iter().any(|step| step.get("if").is_some() || hides(step)))
    }),
    jobs_limited: jobs.len() == limits.len()
      && limits.iter().all(|(id, minutes)| jobs.get(*id).is_some_and(|job| job["timeout-minutes"] == *minutes)),
  });
  let reason = match fault {
    | None => return Ok(()),
    | Some(PublisherQueueFault::SplitQueue) => {
      format!("every run without a reviewed group of its own must share the fixed group {group} with one waiting run, or runs pile up")
    },
    | Some(PublisherQueueFault::ReplacesOwnRun) => {
      format!("a run that no other run stands in for must keep its own group, or a run in {group} replaces it while it waits")
    },
    | Some(PublisherQueueFault::CancelsActive) => {
      "cancel-in-progress must be false, or steady events cancel every run before it publishes".to_owned()
    },
    | Some(PublisherQueueFault::SilentRun) => {
      "no job or step may have an unreviewed if or a continue-on-error, or a run that reads nothing replaces a waiting run that would have read"
        .to_owned()
    },
    | Some(PublisherQueueFault::LongJob) => {
      let reviewed = limits.iter().map(|(id, minutes)| format!("{id} {minutes}")).collect::<Vec<_>>().join(", ");
      format!("every job must keep its reviewed timeout-minutes ({reviewed}), because a hung job holds the queue of every pull request")
    },
  };
  Err(format!("{file}: {reason} (#2510)").into())
}
