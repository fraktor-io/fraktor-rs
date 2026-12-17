// SPDX-License-Identifier: Apache-2.0
//! One scan reserves capacity even in shadow mode.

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

#[derive(Debug, PartialEq)]
pub enum Verdict {
  OutOfQuota,
  WithinCap,
  AtCapacity,
  InvalidCap,
}

pub struct Budget {
  cap: Option<u32>,
  remaining: u32,
}

impl Budget {
  pub fn new(raw: &str, active: u32) -> Self {
    let cap = if raw.is_empty() {
      Some(10)
    } else if raw.bytes().all(|b| b.is_ascii_digit()) {
      raw.parse().ok()
    } else {
      None
    };
    Self { cap, remaining: cap.unwrap_or(0u32).saturating_sub(active) }
  }

  pub fn cap(&self) -> Option<u32> {
    self.cap
  }

  pub fn remaining(&self) -> u32 {
    self.remaining
  }

  pub fn admit(&mut self, exempt: bool) -> Verdict {
    if exempt {
      Verdict::OutOfQuota
    } else if self.cap.is_none() {
      Verdict::InvalidCap
    } else if self.remaining == 0 {
      Verdict::AtCapacity
    } else {
      self.remaining -= 1;
      Verdict::WithinCap
    }
  }
}

pub fn needs_detail(is_exempt: bool, remaining: u32) -> bool {
  is_exempt || remaining > 0
}

pub fn isolate_forbidden(detail: bool, partial_node: bool, node_path: bool) -> bool {
  detail && (partial_node || node_path)
}
