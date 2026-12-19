// SPDX-License-Identifier: Apache-2.0
//! Decision for one measured value and its configured policy.
#![no_std]

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
  Warn,
  Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finding {
  WithinLimit,
  Warning,
  Error,
}

pub fn classify(score: usize, limit: usize, severity: Severity) -> Finding {
  if score <= limit {
    return Finding::WithinLimit;
  }
  match severity {
    | Severity::Warn => Finding::Warning,
    | Severity::Error => Finding::Error,
  }
}
