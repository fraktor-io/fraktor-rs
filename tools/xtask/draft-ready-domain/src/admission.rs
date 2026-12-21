// SPDX-License-Identifier: Apache-2.0
//! One scan reserves capacity even in shadow mode.

mod backpressure_limit;
pub use backpressure_limit::BackpressureLimit;

pub fn exempt(label: &str) -> bool {
  label.eq_ignore_ascii_case("bug") || label.eq_ignore_ascii_case("security")
}

pub fn active(queued: bool, exempt: bool, green: bool) -> bool {
  !queued && !exempt && !green
}

/// GitHub returns createdAt in canonical UTC order.
#[derive(Eq, PartialEq, Ord, PartialOrd)]
pub struct Priority<'a> {
  regular: bool,
  created: &'a str,
  pub number: u64,
}

impl<'a> Priority<'a> {
  pub fn new(exempt: bool, created: &'a str, number: u64) -> Self {
    Self { regular: !exempt, created, number }
  }

  pub fn exempt(&self) -> bool {
    !self.regular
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

pub fn parse_backpressure_limit(raw: &str) -> BackpressureLimit {
  if raw.is_empty() {
    BackpressureLimit::Unlimited
  } else if raw.bytes().all(|b| b.is_ascii_digit()) {
    match raw.parse::<u32>() {
      | Ok(limit) => BackpressureLimit::Max(limit),
      | Err(_) => BackpressureLimit::Invalid,
    }
  } else {
    BackpressureLimit::Invalid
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

pub fn next_queued_heavy_runs(limit: BackpressureLimit, queued_heavy_runs: u32, verdict: Verdict) -> u32 {
  match (limit, verdict) {
    | (BackpressureLimit::Max(_), Verdict::WithinCap) => queued_heavy_runs.saturating_add(1),
    | _ => queued_heavy_runs,
  }
}

pub fn admit_verdict(
  is_exempt: bool,
  wip_valid: bool,
  limit: BackpressureLimit,
  queued_heavy_runs: u32,
  remaining: u32,
) -> Verdict {
  if is_exempt {
    Verdict::OutOfQuota
  } else if !wip_valid || !is_valid_limit(limit) {
    Verdict::InvalidCap
  } else if is_backpressured(limit, queued_heavy_runs) {
    Verdict::Backpressure
  } else if remaining == 0 {
    Verdict::AtCapacity
  } else {
    Verdict::WithinCap
  }
}

pub fn needs_detail(
  is_exempt: bool,
  wip_valid: bool,
  limit: BackpressureLimit,
  queued_heavy_runs: u32,
  remaining: u32,
) -> bool {
  matches!(
    admit_verdict(is_exempt, wip_valid, limit, queued_heavy_runs, remaining),
    Verdict::OutOfQuota | Verdict::WithinCap
  )
}

pub struct Budget {
  cap: Option<u32>,
  remaining: u32,
  backpressure: BackpressureLimit,
  queued_heavy_runs: u32,
}

impl Budget {
  pub fn new(raw_cap: &str, active: u32, raw_max_queued: &str, queued_heavy_runs: Option<u32>) -> Self {
    let cap = if raw_cap.is_empty() {
      Some(10)
    } else if raw_cap.bytes().all(|b| b.is_ascii_digit()) {
      raw_cap.parse().ok()
    } else {
      None
    };
    let (backpressure, queued_heavy_runs) = match (parse_backpressure_limit(raw_max_queued), queued_heavy_runs) {
      | (BackpressureLimit::Max(max), Some(count)) => (BackpressureLimit::Max(max), count),
      | (BackpressureLimit::Max(_), None) => (BackpressureLimit::Unavailable, 0),
      | (limit, count) => (limit, count.unwrap_or(0)),
    };
    Self { cap, remaining: cap.unwrap_or(0u32).saturating_sub(active), backpressure, queued_heavy_runs }
  }

  pub fn cap(&self) -> Option<u32> {
    self.cap
  }

  pub fn remaining(&self) -> u32 {
    self.remaining
  }

  pub fn backpressure_limit(&self) -> BackpressureLimit {
    self.backpressure
  }

  pub fn queued_heavy_runs(&self) -> Option<u32> {
    if self.backpressure == BackpressureLimit::Unavailable {
      None
    } else {
      Some(self.queued_heavy_runs)
    }
  }

  pub fn is_backpressured(&self) -> bool {
    is_backpressured(self.backpressure, self.queued_heavy_runs)
  }

  pub fn is_invalid(&self) -> bool {
    self.cap.is_none() || !is_valid_limit(self.backpressure)
  }

  pub fn peek(&self, is_exempt: bool) -> Verdict {
    admit_verdict(is_exempt, self.cap.is_some(), self.backpressure, self.queued_heavy_runs, self.remaining)
  }

  pub fn needs_detail(&self, is_exempt: bool) -> bool {
    needs_detail(is_exempt, self.cap.is_some(), self.backpressure, self.queued_heavy_runs, self.remaining)
  }

  pub fn admit(&mut self, is_exempt: bool) -> Verdict {
    let verdict = self.peek(is_exempt);
    if verdict == Verdict::WithinCap {
      self.remaining -= 1;
      self.queued_heavy_runs = next_queued_heavy_runs(self.backpressure, self.queued_heavy_runs, verdict);
    }
    verdict
  }
}

pub fn isolate_forbidden(detail: bool, partial_node: bool, node_path: bool) -> bool {
  detail && (partial_node || node_path)
}
