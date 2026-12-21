// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use serde_json::Value;

use crate::{Failure, PrRunnerCounts};

pub const RUNNERS_PER_PAGE: usize = 100;
pub const MAX_RUNNER_PAGES: u32 = 20;
pub const PR_RUNNER_LABEL: &str = "fraktor-pr";

#[derive(Default)]
pub struct RunnerPages {
  expected_total: Option<u64>,
  seen: HashSet<u64>,
  counts: PrRunnerCounts,
  pages_seen: u32,
}

impl RunnerPages {
  pub fn append(&mut self, body: &Value) -> Result<bool, Failure> {
    let total = body["total_count"].as_u64().ok_or(Failure::Stop("pr-runners", "invalid total_count"))?;
    let runners = body["runners"].as_array().ok_or(Failure::Stop("pr-runners", "invalid runners"))?;
    if self.pages_seen >= MAX_RUNNER_PAGES {
      return Err(Failure::Stop("pr-runners", "runner pagination limit exceeded"));
    }
    if let Some(expected) = self.expected_total {
      if total != expected {
        return Err(Failure::Stop("pr-runners", "runner total_count changed during pagination"));
      }
    } else {
      self.expected_total = Some(total);
    }
    if total > 0 && runners.is_empty() {
      return Err(Failure::Stop("pr-runners", "incomplete runner pages"));
    }
    self.pages_seen += 1;
    for runner in runners {
      self.record_runner(runner)?;
    }
    let seen = self.seen.len() as u64;
    if seen > total {
      return Err(Failure::Stop("pr-runners", "runner count exceeded total_count"));
    }
    if seen == total {
      return Ok(false);
    }
    if runners.len() < RUNNERS_PER_PAGE {
      return Err(Failure::Stop("pr-runners", "incomplete runner pages"));
    }
    if self.pages_seen >= MAX_RUNNER_PAGES {
      return Err(Failure::Stop("pr-runners", "runner pagination limit exceeded"));
    }
    Ok(true)
  }

  fn record_runner(&mut self, runner: &Value) -> Result<(), Failure> {
    let id = runner["id"].as_u64().ok_or(Failure::Stop("pr-runners", "invalid runner id"))?;
    if !self.seen.insert(id) {
      return Err(Failure::Stop("pr-runners", "duplicate runner id"));
    }
    let status = runner["status"]
      .as_str()
      .filter(|s| !s.is_empty())
      .ok_or(Failure::Stop("pr-runners", "invalid runner status"))?;
    let busy = runner["busy"].as_bool().ok_or(Failure::Stop("pr-runners", "invalid runner busy flag"))?;
    let labels = runner["labels"].as_array().ok_or(Failure::Stop("pr-runners", "invalid runner labels"))?;
    let mut is_pr_runner = false;
    for label in labels {
      let name = label["name"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(Failure::Stop("pr-runners", "invalid runner label name"))?;
      if name.eq_ignore_ascii_case(PR_RUNNER_LABEL) {
        is_pr_runner = true;
      }
    }
    if is_pr_runner && status.eq_ignore_ascii_case("online") {
      self.counts.online =
        self.counts.online.checked_add(1).ok_or(Failure::Stop("pr-runners", "online runner count overflow"))?;
      if busy {
        self.counts.busy =
          self.counts.busy.checked_add(1).ok_or(Failure::Stop("pr-runners", "busy runner count overflow"))?;
      }
    }
    Ok(())
  }

  pub fn counts(&self) -> PrRunnerCounts {
    self.counts
  }
}
