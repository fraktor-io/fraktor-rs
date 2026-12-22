// SPDX-License-Identifier: Apache-2.0
//! One scan reserves capacity even in shadow mode.

mod backpressure_limit;
mod dynamic_wip_input;
mod pull_boost_policy;
mod ready_slot;
mod resource_state;
mod runner_headroom_limit;

pub use backpressure_limit::BackpressureLimit;
pub use dynamic_wip_input::DynamicWipInput;
pub use pull_boost_policy::PullBoostPolicy;
pub use ready_slot::ReadySlot;
pub use resource_state::ResourceState;
pub use runner_headroom_limit::RunnerHeadroomLimit;

pub const DEFAULT_BLOCKED_ALLOWANCE: u32 = 3;

pub fn exempt(label: &str) -> bool {
  label.eq_ignore_ascii_case("bug") || label.eq_ignore_ascii_case("security")
}

pub fn classify_ready_slot(
  queued: bool,
  exempt: bool,
  green: bool,
  conflicting: bool,
  has_unresolved_threads: bool,
  has_failed_checks: bool,
) -> ReadySlot {
  if queued || exempt {
    ReadySlot::Exempt
  } else if conflicting || has_unresolved_threads || has_failed_checks {
    ReadySlot::Blocked
  } else if green {
    ReadySlot::Exempt
  } else {
    ReadySlot::Healthy
  }
}

/// GitHub returns createdAt in canonical UTC order.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Priority<'a> {
  regular: bool,
  overlaps_ready: bool,
  created: &'a str,
  pub number: u64,
}

impl<'a> Priority<'a> {
  pub fn new(exempt: bool, overlaps_ready: bool, created: &'a str, number: u64) -> Self {
    Self { regular: !exempt, overlaps_ready, created, number }
  }

  pub fn exempt(&self) -> bool {
    !self.regular
  }

  pub fn overlaps_ready(&self) -> bool {
    self.overlaps_ready
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  OutOfQuota,
  WithinCap,
  AtCapacity,
  Backpressure,
  InvalidCap,
}

fn parse_u32_strict(raw: &str) -> Option<u32> {
  if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
    raw.parse::<u32>().ok()
  } else {
    None
  }
}

pub fn parse_backpressure_limit(raw: &str) -> BackpressureLimit {
  if raw.is_empty() {
    BackpressureLimit::Unlimited
  } else {
    match parse_u32_strict(raw) {
      | Some(limit) => BackpressureLimit::Max(limit),
      | None => BackpressureLimit::Invalid,
    }
  }
}

pub fn parse_runner_headroom_limit(raw: &str) -> RunnerHeadroomLimit {
  if raw.is_empty() {
    RunnerHeadroomLimit::Disabled
  } else {
    match parse_u32_strict(raw) {
      | Some(min_free) => RunnerHeadroomLimit::MinFree(min_free),
      | None => RunnerHeadroomLimit::Invalid,
    }
  }
}

pub fn free_pr_runners(online_pr_runners: u32, busy_pr_runners: u32) -> u32 {
  online_pr_runners.saturating_sub(busy_pr_runners)
}

pub fn effective_ready_cap(policy: PullBoostPolicy, mq_depth: u32) -> u32 {
  if policy.base_cap == 0 || mq_depth >= policy.target_mq_depth {
    policy.base_cap
  } else {
    let ceiling = if policy.boost_max_ready < policy.base_cap { policy.base_cap } else { policy.boost_max_ready };
    let deficit = policy.target_mq_depth.saturating_sub(mq_depth);
    let boosted = policy.base_cap.saturating_add(deficit);
    if boosted < ceiling {
      boosted
    } else {
      ceiling
    }
  }
}

pub fn default_hard_max_ready(boost_max_ready: u32) -> u32 {
  boost_max_ready.saturating_add(DEFAULT_BLOCKED_ALLOWANCE)
}

pub fn remaining_budget(policy: PullBoostPolicy, mq_depth: u32, healthy_ready: u32, blocked_ready: u32) -> u32 {
  let eff_cap = effective_ready_cap(policy, mq_depth);
  let healthy_room = eff_cap.saturating_sub(healthy_ready);
  let total_ready = healthy_ready.saturating_add(blocked_ready);
  let total_room = policy.hard_max_ready.saturating_sub(total_ready);
  if healthy_room < total_room {
    healthy_room
  } else {
    total_room
  }
}

pub fn is_backpressured(limit: BackpressureLimit, queued_heavy_runs: u32) -> bool {
  match limit {
    | BackpressureLimit::Max(max) => queued_heavy_runs > max,
    | BackpressureLimit::Unavailable => true,
    | BackpressureLimit::Unlimited | BackpressureLimit::Invalid => false,
  }
}

pub fn is_valid_limit(limit: BackpressureLimit) -> bool {
  !matches!(limit, BackpressureLimit::Invalid)
}

pub fn is_runner_congested(limit: RunnerHeadroomLimit, free_runners: u32) -> bool {
  match limit {
    | RunnerHeadroomLimit::MinFree(min_free) => free_runners <= min_free,
    | RunnerHeadroomLimit::Unavailable => true,
    | RunnerHeadroomLimit::Disabled | RunnerHeadroomLimit::Invalid => false,
  }
}

pub fn is_valid_headroom_limit(limit: RunnerHeadroomLimit) -> bool {
  !matches!(limit, RunnerHeadroomLimit::Invalid)
}

pub fn is_valid_resources(resources: ResourceState) -> bool {
  is_valid_limit(resources.backpressure) && is_valid_headroom_limit(resources.headroom)
}

pub fn is_resource_congested(resources: ResourceState) -> bool {
  is_backpressured(resources.backpressure, resources.queued_heavy_runs)
    || is_runner_congested(resources.headroom, resources.free_pr_runners)
}

pub fn next_queued_heavy_runs(limit: BackpressureLimit, queued_heavy_runs: u32, verdict: Verdict) -> u32 {
  match (limit, verdict) {
    | (BackpressureLimit::Max(_), Verdict::WithinCap) => queued_heavy_runs.saturating_add(1),
    | _ => queued_heavy_runs,
  }
}

pub fn next_free_pr_runners(limit: RunnerHeadroomLimit, free_runners: u32, verdict: Verdict) -> u32 {
  match (limit, verdict) {
    | (RunnerHeadroomLimit::MinFree(_), Verdict::WithinCap) => 0,
    | _ => free_runners,
  }
}

pub fn refresh_queued_heavy_runs(limit: BackpressureLimit, local_queued: u32, observed_queued: u32) -> u32 {
  match limit {
    | BackpressureLimit::Max(_) => {
      if observed_queued > local_queued {
        observed_queued
      } else {
        local_queued
      }
    },
    | BackpressureLimit::Unlimited | BackpressureLimit::Unavailable | BackpressureLimit::Invalid => local_queued,
  }
}

pub fn refresh_free_pr_runners(limit: RunnerHeadroomLimit, local_free: u32, observed_free: u32) -> u32 {
  match limit {
    | RunnerHeadroomLimit::MinFree(_) => {
      if observed_free < local_free {
        observed_free
      } else {
        local_free
      }
    },
    | RunnerHeadroomLimit::Disabled | RunnerHeadroomLimit::Unavailable | RunnerHeadroomLimit::Invalid => local_free,
  }
}

pub fn admit_verdict(is_exempt: bool, config_valid: bool, resources: ResourceState, remaining: u32) -> Verdict {
  if is_exempt {
    Verdict::OutOfQuota
  } else if !config_valid || !is_valid_resources(resources) {
    Verdict::InvalidCap
  } else if is_resource_congested(resources) {
    Verdict::Backpressure
  } else if remaining == 0 {
    Verdict::AtCapacity
  } else {
    Verdict::WithinCap
  }
}

pub fn needs_detail(is_exempt: bool, config_valid: bool, resources: ResourceState, remaining: u32) -> bool {
  matches!(admit_verdict(is_exempt, config_valid, resources, remaining), Verdict::OutOfQuota | Verdict::WithinCap)
}

pub struct Budget {
  base_cap: Option<u32>,
  boost_max_ready: Option<u32>,
  target_mq_depth: Option<u32>,
  hard_max_ready: Option<u32>,
  policy: Option<PullBoostPolicy>,
  effective_cap: Option<u32>,
  healthy_ready: u32,
  blocked_ready: u32,
  admitted_regular: u32,
  remaining: u32,
  resources: ResourceState,
}

impl Budget {
  pub fn new(input: DynamicWipInput<'_>) -> Self {
    let base_cap = if input.raw_cap.is_empty() { Some(10) } else { parse_u32_strict(input.raw_cap) };
    let parsed_boost = if input.raw_boost_max_ready.is_empty() {
      Some(None)
    } else {
      parse_u32_strict(input.raw_boost_max_ready).map(Some)
    };
    let target_mq_depth =
      if input.raw_target_mq_depth.is_empty() { Some(0) } else { parse_u32_strict(input.raw_target_mq_depth) };
    let parsed_hard_max = if input.raw_hard_max_ready.is_empty() {
      Some(None)
    } else {
      parse_u32_strict(input.raw_hard_max_ready).map(Some)
    };
    let (boost_max_ready, hard_max_ready, policy, effective_cap) =
      match (base_cap, parsed_boost, target_mq_depth, parsed_hard_max) {
        | (Some(base), Some(opt_boost), Some(target), Some(opt_hard)) => {
          let boost = opt_boost.unwrap_or(base);
          let hard = opt_hard.unwrap_or_else(|| default_hard_max_ready(boost));
          if boost < base || hard < boost {
            (Some(boost), Some(hard), None, None)
          } else {
            let policy =
              PullBoostPolicy { base_cap: base, boost_max_ready: boost, target_mq_depth: target, hard_max_ready: hard };
            (Some(boost), Some(hard), Some(policy), Some(effective_ready_cap(policy, input.mq_depth)))
          }
        },
        | (_, opt_boost, _, opt_hard) => (opt_boost.flatten(), opt_hard.flatten(), None, None),
      };
    let (backpressure, queued_heavy_runs) =
      match (parse_backpressure_limit(input.raw_max_queued), input.queued_heavy_runs) {
        | (BackpressureLimit::Max(max), Some(count)) => (BackpressureLimit::Max(max), count),
        | (BackpressureLimit::Max(_), None) => (BackpressureLimit::Unavailable, 0),
        | (limit, count) => (limit, count.unwrap_or(0)),
      };
    let (headroom, free_runners) =
      match (parse_runner_headroom_limit(input.raw_min_free_pr_runners), input.free_pr_runners) {
        | (RunnerHeadroomLimit::MinFree(min_free), Some(free)) => (RunnerHeadroomLimit::MinFree(min_free), free),
        | (RunnerHeadroomLimit::MinFree(_), None) => (RunnerHeadroomLimit::Unavailable, 0),
        | (limit, free) => (limit, free.unwrap_or(0)),
      };
    let remaining = match policy {
      | Some(policy) => remaining_budget(policy, input.mq_depth, input.healthy_ready, input.blocked_ready),
      | None => 0,
    };
    Self {
      base_cap,
      boost_max_ready,
      target_mq_depth,
      hard_max_ready,
      policy,
      effective_cap,
      healthy_ready: input.healthy_ready,
      blocked_ready: input.blocked_ready,
      admitted_regular: 0,
      remaining,
      resources: ResourceState { backpressure, queued_heavy_runs, headroom, free_pr_runners: free_runners },
    }
  }

  pub fn cap(&self) -> Option<u32> {
    self.effective_cap
  }

  pub fn base_cap(&self) -> Option<u32> {
    self.base_cap
  }

  pub fn boost_max_ready(&self) -> Option<u32> {
    self.boost_max_ready
  }

  pub fn target_mq_depth(&self) -> Option<u32> {
    self.target_mq_depth
  }

  pub fn hard_max_ready(&self) -> Option<u32> {
    self.hard_max_ready
  }

  pub fn healthy_ready(&self) -> u32 {
    self.healthy_ready
  }

  pub fn blocked_ready(&self) -> u32 {
    self.blocked_ready
  }

  pub fn remaining(&self) -> u32 {
    self.remaining
  }

  pub fn backpressure_limit(&self) -> BackpressureLimit {
    self.resources.backpressure
  }

  pub fn queued_heavy_runs(&self) -> Option<u32> {
    if self.resources.backpressure == BackpressureLimit::Unavailable {
      None
    } else {
      Some(self.resources.queued_heavy_runs)
    }
  }

  pub fn headroom_limit(&self) -> RunnerHeadroomLimit {
    self.resources.headroom
  }

  pub fn free_pr_runners(&self) -> Option<u32> {
    match self.resources.headroom {
      | RunnerHeadroomLimit::MinFree(_) => Some(self.resources.free_pr_runners),
      | RunnerHeadroomLimit::Disabled | RunnerHeadroomLimit::Unavailable | RunnerHeadroomLimit::Invalid => None,
    }
  }

  pub fn is_backpressured(&self) -> bool {
    is_resource_congested(self.resources)
  }

  pub fn is_invalid(&self) -> bool {
    self.effective_cap.is_none() || !is_valid_resources(self.resources)
  }

  pub fn peek(&self, is_exempt: bool) -> Verdict {
    admit_verdict(is_exempt, self.effective_cap.is_some(), self.resources, self.remaining)
  }

  pub fn needs_detail(&self, is_exempt: bool) -> bool {
    needs_detail(is_exempt, self.effective_cap.is_some(), self.resources, self.remaining)
  }

  pub fn has_pull_boost(&self) -> bool {
    self.policy.is_some_and(|p| p.base_cap > 0 && p.boost_max_ready > p.base_cap && p.target_mq_depth > 0)
  }

  pub fn refresh(&mut self, mq_depth: Option<u32>, queued_heavy_runs: Option<u32>, free_pr_runners: Option<u32>) {
    if let Some(policy) = self.policy {
      if self.has_pull_boost() {
        match mq_depth {
          | Some(observed) => {
            let cap = effective_ready_cap(policy, observed);
            self.effective_cap = Some(cap);
            self.remaining = remaining_budget(
              policy,
              observed,
              self.healthy_ready.saturating_add(self.admitted_regular),
              self.blocked_ready,
            );
          },
          | None => {
            self.effective_cap = Some(policy.base_cap);
            self.remaining = 0;
            if is_valid_limit(self.resources.backpressure) {
              self.resources.backpressure = BackpressureLimit::Unavailable;
              self.resources.queued_heavy_runs = 0;
            }
          },
        }
      }
    }
    if matches!(self.resources.backpressure, BackpressureLimit::Max(_)) {
      match queued_heavy_runs {
        | Some(observed) => {
          self.resources.queued_heavy_runs =
            refresh_queued_heavy_runs(self.resources.backpressure, self.resources.queued_heavy_runs, observed);
        },
        | None => {
          self.resources.backpressure = BackpressureLimit::Unavailable;
          self.resources.queued_heavy_runs = 0;
        },
      }
    }
    if matches!(self.resources.headroom, RunnerHeadroomLimit::MinFree(_)) {
      match free_pr_runners {
        | Some(observed) => {
          self.resources.free_pr_runners =
            refresh_free_pr_runners(self.resources.headroom, self.resources.free_pr_runners, observed);
        },
        | None => {
          self.resources.headroom = RunnerHeadroomLimit::Unavailable;
          self.resources.free_pr_runners = 0;
        },
      }
    }
  }

  pub fn admit(&mut self, is_exempt: bool) -> Verdict {
    let verdict = self.peek(is_exempt);
    if verdict == Verdict::WithinCap {
      self.remaining -= 1;
      self.admitted_regular = self.admitted_regular.saturating_add(1);
      self.resources.queued_heavy_runs =
        next_queued_heavy_runs(self.resources.backpressure, self.resources.queued_heavy_runs, verdict);
      self.resources.free_pr_runners =
        next_free_pr_runners(self.resources.headroom, self.resources.free_pr_runners, verdict);
    }
    verdict
  }
}

pub fn isolate_forbidden(detail: bool, partial_node: bool, node_path: bool) -> bool {
  detail && (partial_node || node_path)
}
