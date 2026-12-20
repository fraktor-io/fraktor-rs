// SPDX-License-Identifier: Apache-2.0
//! Pure verification decision for runtime MBT trace evidence (#1982).
//!
//! No filesystem or environment I/O lives in this module so the decision logic
//! matches `tools/xtask/specs/mbt_evidence.qnt` directly.

use std::collections::{BTreeMap, BTreeSet};

/// Identifies the Cargo package or manifest that owns an MBT registration.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ScopeKind {
  Package(String),
  Manifest(String),
}

/// Unique `(package|manifest, target, test)` identity from `mbt-replays/*.json`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct RegistrationKey {
  pub(crate) scope: ScopeKind,
  pub(crate) target: String,
  pub(crate) test: String,
}

/// Expected runtime evidence for one `mbt-replays/<id>.json` registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RegistrationExpectation {
  pub(crate) id: String,
  pub(crate) key: RegistrationKey,
  pub(crate) expected_spec: String,
}

/// One parsed runtime evidence record emitted during test execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObservedRecord {
  pub(crate) key: RegistrationKey,
  pub(crate) spec: String,
  pub(crate) steps_replayed: u64,
  pub(crate) mode: Option<String>,
  pub(crate) role: Option<String>,
}

/// Verdict codes aligned with `tools/xtask/specs/mbt_evidence.qnt`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VerdictCode {
  MalformedInput,
  MissingRecord,
  ConflictingSpec,
  SpecMismatch,
  ZeroSteps,
}

impl VerdictCode {
  pub(crate) const fn as_str(self) -> &'static str {
    match self {
      | Self::MalformedInput => "malformed_input",
      | Self::MissingRecord => "missing_record",
      | Self::ConflictingSpec => "conflicting_spec",
      | Self::SpecMismatch => "spec_mismatch",
      | Self::ZeroSteps => "zero_steps",
    }
  }
}

/// Concrete divergence reported when runtime evidence does not cover a registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EvidenceDivergence {
  pub(crate) code: VerdictCode,
  pub(crate) registration_id: String,
  pub(crate) test: String,
  pub(crate) detail: String,
}

/// Normalizes a repo-relative path to POSIX separators without leading `./`.
pub(crate) fn normalize_rel_path(raw: &str) -> String {
  let replaced = raw.trim().replace('\\', "/");
  let mut s = replaced.as_str();
  while let Some(rest) = s.strip_prefix("./") {
    s = rest;
  }
  let mut out = String::with_capacity(s.len());
  let mut prev_slash = false;
  for ch in s.chars() {
    if ch == '/' {
      if !prev_slash {
        out.push(ch);
      }
      prev_slash = true;
    } else {
      out.push(ch);
      prev_slash = false;
    }
  }
  out
}

/// Evaluates whether `records` cover every expected registration without malformed input.
pub(crate) fn evaluate(
  registrations: &[RegistrationExpectation],
  records: &[ObservedRecord],
  malformed: &[String],
) -> Vec<EvidenceDivergence> {
  if !malformed.is_empty() {
    return malformed
      .iter()
      .map(|detail| EvidenceDivergence {
        code: VerdictCode::MalformedInput,
        registration_id: "<evidence>".to_string(),
        test: "<input>".to_string(),
        detail: detail.clone(),
      })
      .collect();
  }

  let mut by_key: BTreeMap<&RegistrationKey, Vec<&ObservedRecord>> = BTreeMap::new();
  for record in records {
    by_key.entry(&record.key).or_default().push(record);
  }

  let mut divergences = Vec::new();
  for reg in registrations {
    let Some(matched) = by_key.get(&reg.key) else {
      divergences.push(EvidenceDivergence {
        code: VerdictCode::MissingRecord,
        registration_id: reg.id.clone(),
        test: reg.key.test.clone(),
        detail: format!("no runtime evidence record found; expected spec `{}`", reg.expected_spec),
      });
      continue;
    };

    let distinct_specs: BTreeSet<&str> = matched.iter().map(|r| r.spec.as_str()).collect();
    if distinct_specs.len() > 1 {
      let observed: Vec<&str> = distinct_specs.into_iter().collect();
      divergences.push(EvidenceDivergence {
        code: VerdictCode::ConflictingSpec,
        registration_id: reg.id.clone(),
        test: reg.key.test.clone(),
        detail: format!("conflicting specs recorded: [{}]; expected `{}`", observed.join(", "), reg.expected_spec),
      });
      continue;
    }

    let observed_spec = matched[0].spec.as_str();
    if observed_spec != reg.expected_spec {
      divergences.push(EvidenceDivergence {
        code: VerdictCode::SpecMismatch,
        registration_id: reg.id.clone(),
        test: reg.key.test.clone(),
        detail: format!("expected spec `{}`, observed `{observed_spec}`", reg.expected_spec),
      });
      continue;
    }

    let min_steps = matched.iter().map(|r| r.steps_replayed).min().unwrap_or(0);
    if min_steps < 1 {
      divergences.push(EvidenceDivergence {
        code: VerdictCode::ZeroSteps,
        registration_id: reg.id.clone(),
        test: reg.key.test.clone(),
        detail: format!("expected steps_replayed >= 1 for spec `{}`, observed {min_steps}", reg.expected_spec),
      });
    }
  }

  divergences
}

#[cfg(test)]
#[path = "decision_test.rs"]
mod tests;
