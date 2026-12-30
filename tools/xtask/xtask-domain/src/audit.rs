// SPDX-License-Identifier: Apache-2.0
use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};

use crate::{
  evidence::{
    binding_valid, verified, Row, RunBinding, VerifyError, EXECUTION_HOST_PLATFORMS, EXECUTION_HOST_PREFIX,
    ITF_MBT_OBLIGATION, ITF_MBT_SHARDS, MERGE_GROUP_PREFLIGHT_OBLIGATION, MERGE_GROUP_TESTS_GATE_OBLIGATION,
    MERGE_GROUP_TESTS_OBLIGATION, MERGE_GROUP_TESTS_SHARDS, QUINT_SHARD_PREFIX, TWO_SHARDS,
  },
  evidence_policy::{
    fast_gates_passed, is_fast_gates_companion, resolve_check_provenance, shard_index_valid, CheckScope, CompanionFacts,
  },
  selection::Plan,
};

pub const CHECK_JOB_NAME: &str = "Run CI / check";
pub const CHECK_LINTS_JOB_NAME: &str = "Run CI / check-lints";
pub const CHECK_TESTS_JOB_NAME: &str = "Run CI / check-tests";
/// The check of a skipped `check-tools`: GitHub reports a matrix job that it skips once, without a
/// shard.
pub const CHECK_TOOLS_JOB_NAME: &str = "Run CI / check-tools";
pub const CHECK_TOOLS_SHARD_JOB_NAMES: [&str; 2] = ["Run CI / check-tools (1)", "Run CI / check-tools (2)"];
pub const MERGE_GROUP_PREFLIGHT_JOB_NAME: &str = "Run CI / merge-group-preflight";
pub const MERGE_GROUP_TESTS_JOB_NAME: &str = "Run CI / merge-group-tests";
pub const MERGE_GROUP_TESTS_GATE_JOB_NAME: &str = "Run CI / merge-group-tests-gate";
pub const FAST_GATES_AISLOP_JOB_NAME: &str = "Run CI / fast-gates-aislop";
pub const KERNEL_NO_STD_JOB_NAME: &str = "Run CI / kernel-no-std";
pub const EXECUTION_HOST_MACOS_JOB_NAME: &str = "Run CI / execution-host-link-check";
pub const SYN_CHECKER_STEP: &str = "syn checker";
pub const QUINT_SHARDS_STEP: &str = "quint shards domain (#2620)";
pub const KERNEL_NO_STD_STEP: &str = "kernel unit tests with the blocking waits (#950)";
pub const EXECUTION_HOST_LINUX_STEP: &str = "execution host link check (#946)";
pub const EMBEDDED_LINK_STEP: &str = "embedded link check (#1013)";
pub const CONDITION_ONE_STEP: &str = "Count the clones per message with coverage";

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
  pub run:        Option<u64>,
  pub attempt:    Option<u32>,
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

fn map_independent_name(name: &str) -> Option<&'static str> {
  match name {
    | "Docs public hygiene" | "docs-ci/hygiene" => Some("docs-ci/hygiene"),
    | "Website check" | "docs-ci/website" => Some("docs-ci/website"),
    | "Doc semantic verify" | "docs-ci/semantic" => Some("docs-ci/semantic"),
    | _ => None,
  }
}

fn map_primary_name(name: &str) -> Option<&'static str> {
  match name {
    | CHECK_JOB_NAME | "check" => Some("check"),
    | "Run CI / fast-gates" | "fast-gates" => Some("fast-gates"),
    | MERGE_GROUP_TESTS_GATE_JOB_NAME | "merge-group-tests-gate" => Some(MERGE_GROUP_TESTS_GATE_OBLIGATION),
    | "Run CI / docs-check" | "docs-check" => Some("docs-check"),
    | "Run CI / windows" | "windows" => Some("windows"),
    | "Run CI / id-allocator" | "id-allocator" => Some("id-allocator"),
    | "Run CI / no-std-reentry" | "no-std-reentry" => Some("heavy/no-std-reentry"),
    | "Run CI / trusted-base" | "trusted-base" => Some("trusted-base"),
    | "Run CI / candidate" | "candidate" => Some("candidate"),
    | "Run CI / itf-cache-verify" | "itf-cache-verify" => Some("itf-cache-verify"),
    | "Run CI / quint-pr-checks" | "quint-pr-checks" => Some("quint-pr-checks"),
    | "Run CI / quint-parts" | "quint-parts" => Some("quint-parts"),
    | "Run CI / quint-end" | "quint-end" => Some("quint-end"),
    | "Tools CI / tools-locked" | "tools-locked" => Some("tools-locked"),
    | "Tools CI / tools-quint" | "tools-quint" => Some("tools-quint"),
    | "Tools CI / tools-cli-mbt" | "tools-cli-mbt" => Some("tools-cli-mbt"),
    | "Tools CI / tools-negative" | "tools-negative" => Some("tools-negative"),
    | "Tools CI / tools-lean" | "tools-lean" => Some("tools-lean"),
    | "Tools CI / tools-axioms" | "tools-axioms" => Some("tools-axioms"),
    | _ => None,
  }
}

fn map_simple_name(name: &str) -> Option<&'static str> {
  map_primary_name(name).or_else(|| map_independent_name(name))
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
    return (valid_part && shard_index_valid(k, n)).then_some((part, k, n));
  }
  let valid_part = trimmed.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
  valid_part.then_some((trimmed, 1, 1))
}

fn is_pr_syn_checker_job(event: &str, name: &str) -> bool {
  event == "pull_request" && matches!(name, CHECK_LINTS_JOB_NAME | "check-lints")
}

fn is_pr_quint_shards_job(event: &str, name: &str) -> bool {
  let check_tools = strip_parens(name, &["Run CI / check-tools (", "check-tools ("]);
  event == "pull_request"
    && (check_tools.is_some_and(|shard| TWO_SHARDS.contains(&shard))
      || matches!(name, CHECK_TESTS_JOB_NAME | "check-tests"))
}

fn push_syn_checker_steps<'a>(job: &Job<'a>, binding: RunBinding<'a>, passed: bool, out: &mut Vec<NormalizedRow<'a>>) {
  for step in &job.steps {
    if step.name == SYN_CHECKER_STEP {
      let step_passed = passed && step.conclusion == "success";
      out.push(NormalizedRow { obligation: "syn_checker".to_string(), binding, passed: step_passed });
    }
  }
}

fn push_step_job<'a>(
  job: &Job<'a>,
  binding: RunBinding<'a>,
  passed: bool,
  syn_checker: bool,
  quint_shards: bool,
  out: &mut Vec<NormalizedRow<'a>>,
) {
  let mut emitted_failed_step = false;
  // The shard of `check-tools` that does not run the quint step reports it as skipped and proves
  // nothing about it. If no job runs the step, its obligation is missing.
  for step in &job.steps {
    let step_passed = passed && step.conclusion == "success";
    if syn_checker && step.name == SYN_CHECKER_STEP {
      emitted_failed_step |= !step_passed;
      out.push(NormalizedRow { obligation: "syn_checker".to_string(), binding, passed: step_passed });
    } else if quint_shards && step.name == QUINT_SHARDS_STEP && step.conclusion != "skipped" {
      emitted_failed_step |= !step_passed;
      for ob in QUINT_SHARDS_OBLIGATIONS {
        out.push(NormalizedRow { obligation: ob.to_string(), binding, passed: step_passed });
      }
    }
  }
  if !passed && !emitted_failed_step {
    out.push(NormalizedRow { obligation: job.name.to_string(), binding, passed: false });
  }
}

fn push_kernel_short_checks<'a>(
  job: &Job<'a>,
  binding: RunBinding<'a>,
  passed: bool,
  out: &mut Vec<NormalizedRow<'a>>,
) {
  let mut emitted = false;
  let mut emitted_failed = false;
  for step in &job.steps {
    if step.conclusion == "skipped" {
      continue;
    }
    let obligation = match step.name {
      | KERNEL_NO_STD_STEP => Some("heavy/kernel-no-std"),
      | EXECUTION_HOST_LINUX_STEP => Some("heavy/execution-host-link-check:ubuntu-latest"),
      | EMBEDDED_LINK_STEP => Some("heavy/embedded-link-check"),
      | CONDITION_ONE_STEP => Some("heavy/condition-one-coverage"),
      | _ => None,
    };
    if let Some(ob) = obligation {
      emitted = true;
      let step_passed = passed && step.conclusion == "success";
      emitted_failed |= !step_passed;
      out.push(NormalizedRow { obligation: ob.to_string(), binding, passed: step_passed });
    }
  }
  if !emitted {
    out.push(NormalizedRow { obligation: "heavy/kernel-no-std".to_string(), binding, passed });
  } else if !passed && !emitted_failed {
    out.push(NormalizedRow { obligation: job.name.to_string(), binding, passed: false });
  }
}

/// `fast-gates-aislop` holds check:aislop and the dependency licenses, so the obligation
/// `fast-gates` passes only when that job succeeded in the same run.
fn pass_fast_gates_with_its_other_half(rows: &mut [NormalizedRow<'_>], capture: &Capture<'_>) {
  for row in rows.iter_mut().filter(|row| row.obligation == "fast-gates") {
    let gates = row.binding;
    let is_companion = |facts| is_fast_gates_companion(facts, gates.run, gates.attempt);
    let job = capture.jobs.iter().any(|job| {
      is_companion(CompanionFacts {
        named:       is_fast_gates_aislop(job.name),
        succeeded:   job.conclusion == "success",
        same_head:   job.head == gates.head,
        has_run:     true,
        run:         job.run,
        has_attempt: true,
        attempt:     job.attempt,
      })
    });
    let check = capture.checks.iter().any(|check| {
      is_companion(CompanionFacts {
        named:       is_fast_gates_aislop(check.name),
        succeeded:   check.conclusion == "success",
        same_head:   check.head == gates.head,
        has_run:     check.run.is_some(),
        run:         check.run.unwrap_or(0),
        has_attempt: check.attempt.is_some(),
        attempt:     check.attempt.unwrap_or(0),
      })
    });
    row.passed = fast_gates_passed(row.passed, job, check);
  }
}

fn is_fast_gates_aislop(name: &str) -> bool {
  matches!(name, FAST_GATES_AISLOP_JOB_NAME | "fast-gates-aislop")
}

struct QuintTracking {
  saw_shard:    bool,
  all_passed:   bool,
  explicit_end: bool,
}

fn normalize_job<'a>(
  job: &Job<'a>,
  base_binding: RunBinding<'a>,
  quint: &mut QuintTracking,
  rows: &mut Vec<NormalizedRow<'a>>,
) {
  if job.conclusion == "skipped" {
    return;
  }
  let binding = RunBinding { head: job.head, run: job.run, attempt: job.attempt, ..base_binding };
  let passed = job.conclusion == "success";
  if matches!(job.name, MERGE_GROUP_PREFLIGHT_JOB_NAME | "merge-group-preflight") {
    rows.push(NormalizedRow { obligation: MERGE_GROUP_PREFLIGHT_OBLIGATION.to_string(), binding, passed });
    if base_binding.event == "merge_group" {
      push_syn_checker_steps(job, binding, passed, rows);
    }
    return;
  }
  for (obligation, shards, prefixes) in [
    (MERGE_GROUP_TESTS_OBLIGATION, &MERGE_GROUP_TESTS_SHARDS[..], [
      "Run CI / merge-group-tests (",
      "merge-group-tests (",
    ]),
    (ITF_MBT_OBLIGATION, &ITF_MBT_SHARDS[..], ["Run CI / itf-mbt (", "itf-mbt ("]),
  ] {
    if let Some(shard) = strip_parens(job.name, &prefixes) {
      let ok = passed && shards.contains(&shard);
      rows.push(NormalizedRow { obligation: format!("{obligation}:{shard}"), binding, passed: ok });
      return;
    }
  }
  let syn_job = is_pr_syn_checker_job(base_binding.event, job.name);
  let shards_job = is_pr_quint_shards_job(base_binding.event, job.name);
  if syn_job || shards_job {
    push_step_job(job, binding, passed, syn_job, shards_job, rows);
    return;
  }
  if matches!(job.name, KERNEL_NO_STD_JOB_NAME | "kernel-no-std") {
    push_kernel_short_checks(job, binding, passed, rows);
    return;
  }
  if matches!(job.name, EXECUTION_HOST_MACOS_JOB_NAME | "execution-host-link-check") {
    rows.push(NormalizedRow {
      obligation: format!("{EXECUTION_HOST_PREFIX}{}", EXECUTION_HOST_PLATFORMS[1]),
      binding,
      passed,
    });
    return;
  }
  if let Some(label) = strip_parens(job.name, &["Run CI / quint (", "quint ("]) {
    quint.saw_shard = true;
    if let Some((part, k, n)) = parse_quint_label(label) {
      quint.all_passed &= passed;
      rows.push(NormalizedRow { obligation: format!("{QUINT_SHARD_PREFIX}{part}:{k}/{n}"), binding, passed });
    } else {
      quint.all_passed = false;
      rows.push(NormalizedRow { obligation: format!("{QUINT_SHARD_PREFIX}invalid:{label}"), binding, passed: false });
    }
    return;
  }
  if let Some(ob) = map_simple_name(job.name) {
    if ob == "quint-end" {
      quint.explicit_end = true;
    }
    rows.push(NormalizedRow { obligation: ob.to_string(), binding, passed });
  } else if !passed {
    rows.push(NormalizedRow { obligation: job.name.to_string(), binding, passed: false });
  }
}

pub fn normalize<'a>(capture: &Capture<'a>) -> Result<Vec<NormalizedRow<'a>>, VerifyError> {
  if !binding_valid(capture.binding) {
    return Err(VerifyError::InvalidBinding);
  }
  let mut rows = Vec::new();
  let mut quint = QuintTracking { saw_shard: false, all_passed: true, explicit_end: false };

  for job in &capture.jobs {
    normalize_job(job, capture.binding, &mut quint, &mut rows);
  }

  if quint.saw_shard && !quint.explicit_end {
    rows.push(NormalizedRow {
      obligation: "quint-end".to_string(),
      binding:    capture.binding,
      passed:     quint.all_passed,
    });
  }

  for check in &capture.checks {
    if check.conclusion == "skipped" {
      continue;
    }
    let (scope, mapped) = if let Some(ob) = map_independent_name(check.name) {
      (CheckScope::Independent, Some(ob))
    } else if let Some(ob) = map_primary_name(check.name) {
      (CheckScope::Primary, Some(ob))
    } else {
      (CheckScope::Unmapped, None)
    };
    let prov = resolve_check_provenance(
      scope,
      capture.binding.run,
      capture.binding.attempt,
      check.run.is_some(),
      check.run.unwrap_or(0),
      check.attempt.is_some(),
      check.attempt.unwrap_or(0),
    );
    let binding = RunBinding { head: check.head, run: prov.run, attempt: prov.attempt, ..capture.binding };
    let passed = check.conclusion == "success";
    if let Some(ob) = mapped {
      rows.push(NormalizedRow { obligation: ob.to_string(), binding, passed });
    } else if !passed {
      rows.push(NormalizedRow { obligation: check.name.to_string(), binding, passed: false });
    }
  }

  // After both loops, because a job or a check can report `fast-gates`.
  pass_fast_gates_with_its_other_half(&mut rows, capture);

  Ok(rows)
}

pub fn audit<'a>(plan: &Plan, capture: &Capture<'a>) -> Result<Vec<NormalizedRow<'a>>, VerifyError> {
  let normalized = normalize(capture)?;
  let borrowed: Vec<Row<'_>> = normalized.iter().map(NormalizedRow::as_row).collect();
  verified(plan, capture.binding, &borrowed)?;
  Ok(normalized)
}
