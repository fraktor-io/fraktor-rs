// SPDX-License-Identifier: Apache-2.0
use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};

use crate::{
  evidence::{
    binding_valid, verified, Row, RunBinding, VerifyError, EXECUTION_HOST_PLATFORMS, EXECUTION_HOST_PREFIX,
    QUINT_SHARD_PREFIX,
  },
  selection::Plan,
};

pub const CHECK_JOB_NAME: &str = "Run CI / check";
pub const SYN_CHECKER_STEP: &str = "syn checker";
pub const QUINT_SHARDS_STEP: &str = "quint shards domain (#2620)";

pub const QUINT_SHARDS_OBLIGATIONS: [&str; 5] = [
  "quint-shards",
  "quint-shards-accepts-any-split",
  "quint-shards-accepts-unreceived-plan",
  "quint-shards-leaves-out-when-all",
  "quint-shards-publishes-without-every",
];

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Step<'a> {
  pub name:       &'a str,
  pub conclusion: &'a str,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Job<'a> {
  pub name:       &'a str,
  pub conclusion: &'a str,
  pub head:       &'a str,
  pub run:        u64,
  pub attempt:    u32,
  pub steps:      Vec<Step<'a>>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Check<'a> {
  pub name:       &'a str,
  pub conclusion: &'a str,
  pub head:       &'a str,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Capture<'a> {
  pub binding: RunBinding<'a>,
  pub jobs:    Vec<Job<'a>>,
  pub checks:  Vec<Check<'a>>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct NormalizedRow<'a> {
  pub obligation: String,
  pub binding:    RunBinding<'a>,
  pub passed:     bool,
}

impl<'a> NormalizedRow<'a> {
  pub fn as_row(&self) -> Row<'_> {
    Row { obligation: &self.obligation, binding: self.binding, passed: self.passed }
  }
}

fn map_simple_name(name: &str) -> Option<&'static str> {
  match name {
    | "Run CI / fast-gates" | "fast-gates" => Some("fast-gates"),
    | "Run CI / docs-check" | "docs-check" => Some("docs-check"),
    | "Run CI / windows" | "windows" => Some("windows"),
    | "Run CI / id-allocator" | "id-allocator" => Some("id-allocator"),
    | "Run CI / no-std-reentry" | "no-std-reentry" => Some("heavy/no-std-reentry"),
    | "Run CI / kernel-no-std" | "kernel-no-std" => Some("heavy/kernel-no-std"),
    | "Run CI / embedded-link-check" | "embedded-link-check" => Some("heavy/embedded-link-check"),
    | "Run CI / fsm-timer-scan-coverage" | "fsm-timer-scan-coverage" => Some("heavy/fsm-timer-scan-coverage"),
    | "Run CI / condition-one-coverage" | "condition-one-coverage" => Some("heavy/condition-one-coverage"),
    | "Run CI / trusted-base" | "trusted-base" => Some("trusted-base"),
    | "Run CI / candidate" | "candidate" => Some("candidate"),
    | "Run CI / quint-parts" | "quint-parts" => Some("quint-parts"),
    | "Run CI / quint-end" | "quint-end" => Some("quint-end"),
    | "Tools CI / tools-locked" | "tools-locked" => Some("tools-locked"),
    | "Tools CI / tools-quint" | "tools-quint" => Some("tools-quint"),
    | "Tools CI / tools-cli-mbt" | "tools-cli-mbt" => Some("tools-cli-mbt"),
    | "Tools CI / tools-negative" | "tools-negative" => Some("tools-negative"),
    | "Tools CI / tools-lean" | "tools-lean" => Some("tools-lean"),
    | "Tools CI / tools-axioms" | "tools-axioms" => Some("tools-axioms"),
    | "Docs public hygiene" | "docs-ci/hygiene" => Some("docs-ci/hygiene"),
    | "Website check" | "docs-ci/website" => Some("docs-ci/website"),
    | "Doc semantic verify" | "docs-ci/semantic" => Some("docs-ci/semantic"),
    | _ => None,
  }
}

fn strip_parens<'a>(name: &'a str, prefixes: &[&str]) -> Option<&'a str> {
  for prefix in prefixes {
    if let Some(rest) = name.strip_prefix(prefix) {
      return rest.strip_suffix(')');
    }
  }
  None
}

fn parse_quint_label(label: &str) -> Option<(&str, u8, u8)> {
  let trimmed = label.trim();
  if trimmed.is_empty() {
    return None;
  }
  if let Some((part, frac)) = trimmed.split_once(' ') {
    let (k, n) = frac.trim().split_once('/')?;
    let k: u8 = k.parse().ok()?;
    let n: u8 = n.parse().ok()?;
    let valid_part = !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    return (valid_part && n > 0 && k >= 1 && k <= n).then_some((part, k, n));
  }
  let valid_part = trimmed.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
  valid_part.then_some((trimmed, 1, 1))
}

fn push_check_job<'a>(job: &Job<'a>, binding: RunBinding<'a>, passed: bool, out: &mut Vec<NormalizedRow<'a>>) {
  out.push(NormalizedRow { obligation: "check".to_string(), binding, passed });
  for step in &job.steps {
    let step_passed = passed && step.conclusion == "success";
    if step.name == SYN_CHECKER_STEP {
      out.push(NormalizedRow { obligation: "syn_checker".to_string(), binding, passed: step_passed });
    } else if step.name == QUINT_SHARDS_STEP {
      for ob in QUINT_SHARDS_OBLIGATIONS {
        out.push(NormalizedRow { obligation: ob.to_string(), binding, passed: step_passed });
      }
    }
  }
}

pub fn normalize<'a>(capture: &Capture<'a>) -> Result<Vec<NormalizedRow<'a>>, VerifyError> {
  if !binding_valid(capture.binding) {
    return Err(VerifyError::InvalidBinding);
  }
  let mut rows = Vec::new();
  let mut saw_quint_shard = false;
  let mut all_quint_passed = true;
  let mut explicit_quint_end = false;

  for job in &capture.jobs {
    let binding = RunBinding { head: job.head, run: job.run, attempt: job.attempt, ..capture.binding };
    let passed = job.conclusion == "success";

    if job.name == CHECK_JOB_NAME || job.name == "check" {
      push_check_job(job, binding, passed, &mut rows);
      continue;
    }
    if let Some(platform) =
      strip_parens(job.name, &["Run CI / execution-host-link-check (", "execution-host-link-check ("])
    {
      let ok = passed && EXECUTION_HOST_PLATFORMS.contains(&platform);
      rows.push(NormalizedRow { obligation: format!("{EXECUTION_HOST_PREFIX}{platform}"), binding, passed: ok });
      continue;
    }
    if let Some(label) = strip_parens(job.name, &["Run CI / quint (", "quint ("]) {
      saw_quint_shard = true;
      if let Some((part, k, n)) = parse_quint_label(label) {
        all_quint_passed &= passed;
        rows.push(NormalizedRow { obligation: format!("{QUINT_SHARD_PREFIX}{part}:{k}/{n}"), binding, passed });
      } else {
        all_quint_passed = false;
        rows.push(NormalizedRow { obligation: format!("{QUINT_SHARD_PREFIX}invalid:{label}"), binding, passed: false });
      }
      continue;
    }
    if let Some(ob) = map_simple_name(job.name) {
      if ob == "quint-end" {
        explicit_quint_end = true;
      }
      rows.push(NormalizedRow { obligation: ob.to_string(), binding, passed });
    } else if !passed {
      rows.push(NormalizedRow { obligation: job.name.to_string(), binding, passed: false });
    }
  }

  if saw_quint_shard && !explicit_quint_end {
    rows.push(NormalizedRow {
      obligation: "quint-end".to_string(),
      binding:    capture.binding,
      passed:     all_quint_passed,
    });
  }

  for check in &capture.checks {
    let binding = RunBinding { head: check.head, ..capture.binding };
    let passed = check.conclusion == "success";
    if let Some(ob) = map_simple_name(check.name) {
      rows.push(NormalizedRow { obligation: ob.to_string(), binding, passed });
    } else if !passed {
      rows.push(NormalizedRow { obligation: check.name.to_string(), binding, passed: false });
    }
  }

  Ok(rows)
}

pub fn audit<'a>(plan: &Plan, capture: &Capture<'a>) -> Result<Vec<NormalizedRow<'a>>, VerifyError> {
  let normalized = normalize(capture)?;
  let borrowed: Vec<Row<'_>> = normalized.iter().map(NormalizedRow::as_row).collect();
  verified(plan, capture.binding, &borrowed)?;
  Ok(normalized)
}
