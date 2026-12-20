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

/// Where a scan reads its rules ledger from (#1873).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LedgerSource {
  /// The rules.json of the checkout the checker was built from.
  BuiltIn,
  /// The file given with `--ledger`, for a tree that is not a checkout with its own rules.json.
  Explicit,
  /// `--ledger` inside a checkout with its own rules.json, which only the built-in ledger may judge.
  Refused,
}

/// A checker built at the base commit judges a candidate checkout by the base rules, never the candidate's.
pub fn ledger_source(explicit: bool, checkout_ledger: bool) -> LedgerSource {
  match (explicit, checkout_ledger) {
    | (false, _) => LedgerSource::BuiltIn,
    | (true, false) => LedgerSource::Explicit,
    | (true, true) => LedgerSource::Refused,
  }
}
