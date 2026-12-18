// SPDX-License-Identifier: Apache-2.0
//! Scoring and decision rules of the PR-Agent evaluation harness (#1118), written before the first
//! run. Every rule compares integers, so no rounding decides an arm.
#![no_std]
mod patterns;
pub use patterns::{non_finding, NonFinding};

/// Inclusive line range of a finding in one file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LineRange {
  pub first: u32,
  pub last:  u32,
}

/// A finding recurs as a labelled one when both cite overlapping lines of the same path.
pub fn overlaps(a: LineRange, b: LineRange) -> bool {
  a.first <= b.last && b.first <= a.last
}

/// Pooled counts of one arm over its runs. `slots` is runs times frozen pull requests.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Tally {
  pub valid:          u32,
  pub false_findings: u32,
  pub non_valid:      u32,
  pub slots:          u32,
  pub pattern_hits:   u32,
  pub unlabelled:     u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reason {
  Unlabelled,
  NoDecidedFindings,
  PrecisionBelowHalf,
  WilsonLowerBound,
  NonValidPerPr,
  NonFindingPattern,
}

/// Whether PR-Agent output may become blocking again. A rejection names the first failed rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
  Blocking,
  Rejected(Reason),
}

/// At least one finding is valid or false, so precision is defined.
pub fn decided(valid: u32, false_findings: u32) -> bool {
  valid > 0 || false_findings > 0
}

/// valid / (valid + false) is at least 50%.
pub fn at_least_half(valid: u32, false_findings: u32) -> bool {
  false_findings <= valid
}

/// Non-valid findings per pull request average at most one.
pub fn per_pr_within(non_valid: u32, slots: u32) -> bool {
  non_valid <= slots
}

/// The lower bound of the 95% Wilson interval (z = 1.96) of `k` successes out of `k + misses`
/// lies above 30%.
///
/// A candidate `p` below the point estimate lies under the lower bound exactly when
/// `n (k/n - p)^2 > z^2 p (1 - p)`. With `p = 3/10` and `z^2 = 38416/10000` this is
/// `(10k - 3n)^2 * 10000 > 806736 n`.
pub fn wilson_lower_above_30(k: u32, misses: u32) -> bool {
  let n = k as u128 + misses as u128;
  let lead = 10 * k as u128;
  let floor = 3 * n;
  if lead <= floor {
    return false;
  }
  let gap = lead - floor;
  gap * gap * 10000 > 806736 * n
}

/// Applies the blocking bar of #1118 in a fixed order.
pub fn verdict(
  labelled: bool,
  decided: bool,
  precision: bool,
  wilson: bool,
  per_pr: bool,
  pattern_free: bool,
) -> Verdict {
  if !labelled {
    Verdict::Rejected(Reason::Unlabelled)
  } else if !decided {
    Verdict::Rejected(Reason::NoDecidedFindings)
  } else if !precision {
    Verdict::Rejected(Reason::PrecisionBelowHalf)
  } else if !wilson {
    Verdict::Rejected(Reason::WilsonLowerBound)
  } else if !per_pr {
    Verdict::Rejected(Reason::NonValidPerPr)
  } else if !pattern_free {
    Verdict::Rejected(Reason::NonFindingPattern)
  } else {
    Verdict::Blocking
  }
}

pub fn bar(t: Tally) -> Verdict {
  verdict(
    t.unlabelled == 0,
    decided(t.valid, t.false_findings),
    at_least_half(t.valid, t.false_findings),
    wilson_lower_above_30(t.valid, t.false_findings),
    per_pr_within(t.non_valid, t.slots),
    t.pattern_hits == 0,
  )
}

/// Non-valid findings of each of the three runs of one arm on the same frozen set.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Runs {
  pub first:  u32,
  pub second: u32,
  pub third:  u32,
}

pub fn total(r: Runs) -> u64 {
  r.first as u64 + r.second as u64 + r.third as u64
}

/// The run-to-run spread, max minus min.
pub fn spread(r: Runs) -> u64 {
  let high = if r.first > r.second { r.first } else { r.second };
  let high = if high > r.third { high } else { r.third };
  let low = if r.first < r.second { r.first } else { r.second };
  let low = if low < r.third { low } else { r.third };
  (high - low) as u64
}

/// An arm is adopted only if every labelled valid finding recurs at least as often as in A0 and
/// its mean non-valid count falls below A0's by more than A0's spread:
/// `total(a0)/3 - total(arm)/3 > spread(a0)`.
pub fn adopt(a0: Runs, arm: Runs, recurrence_kept: bool) -> bool {
  if !recurrence_kept {
    return false;
  }
  total(a0) > total(arm) + 3 * spread(a0)
}

/// The arm at least halves the mean non-valid count of A0.
pub fn halves(a0: Runs, arm: Runs) -> bool {
  2 * total(arm) <= total(a0)
}
