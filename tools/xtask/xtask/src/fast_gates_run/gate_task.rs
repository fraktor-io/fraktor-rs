// SPDX-License-Identifier: Apache-2.0
//! Fast-gate task definition, manifest parsing, LPT weighting, and Cargo resource tagging.

/// Approximate durations (seconds) used for Longest-Processing-Time-First scheduling.
const TASK_WEIGHTS: &[(&str, u32)] = &[
  ("ledger/tools/verify_green_test.py", 61),
  ("scripts/select_fast_gates_audit_test.py", 58),
  ("xtask public-api-coverage", 54),
  ("scripts/workflow_triggers_test.py", 42),
  ("ledger-scala-cases reads pekko/ as the Python scanner did", 37),
  ("scripts/bug_pr_mbt_test.py", 25),
  ("scripts/quint_check_specs_test.py", 25),
  ("scripts/check_mbt_gate.py", 24),
  ("ledger/tools/verify_red_test.py", 22),
  (".github/tests/test_release_workflow_shape.py", 19),
  ("ledger/tools/pekko_baseline_test.py", 17),
  ("ledger/tools/pekko_baseline.py check-ledger", 17),
  ("scripts/check_mbt_gate_traces_test.py", 17),
  ("xtask check-workflows", 13),
  ("scripts/check_domain_lean_coverage_test.py", 10),
  ("scripts/check_mbt_gate.py --io-adaptor", 10),
  ("scripts/check_public_hygiene.py", 10),
  ("scripts/actor_internal_hook_test.py", 9),
  ("scripts/check_mbt_gate_test.py", 9),
  (".github/tests/test_release_gate.py", 9),
  ("ledger/tools/cargo_test_target_test.py", 8),
  ("scripts/check_pr_entry_test.py", 8),
  (".github/tests/test_release_standalone_locks.py", 8),
  ("scripts/check_test_time_factor.py", 7),
  ("xtask spec-kind", 7),
];

/// Tasks whose passing output carries continuous warning diagnostics that must never be swallowed.
const PASS_WARNING_TASKS: &[&str] = &["xtask mbt-replay-policy", "xtask qnt-spec-lint", "xtask itf-cache size-cap"];

/// Tasks that invoke real cargo/rustc and must not contend concurrently on `target/` or Cargo
/// locks.
const CARGO_TASKS: &[&str] = &[
  "xtask mbt-replay-policy",
  "ledger-scala-cases reads pekko/ as the Python scanner did",
  "xtask tests that read ledger/nodes.yaml",
  "ledger/tools/cargo_test_target_test.py",
  "scripts/actor_internal_hook_test.py",
  ".github/tests/test_release_gate.py",
  ".github/tests/test_release_standalone_locks.py",
  ".github/tests/test_release_workflow_shape.py",
  "scripts/check_crate_packaging.py",
  "scripts/check_crate_packaging_test.py",
];

/// Tasks that build `tools/syn-check` in its own `target/`. They wait for each other, and not for
/// `CARGO_TASKS`, which never write there: as one chain the two groups took longer than the rest of
/// the gates on a runner with three processors.
const SYN_CHECK_TASKS: &[&str] = &[
  "xtask public-api-coverage",
  "ledger/tools/verify_green_test.py",
  "scripts/check_test_time_factor.py",
  "scripts/check_test_time_factor_test.py",
];

/// Python tasks that start `cargo run` on `tools/xtask` themselves.
/// A task missing here can be killed on macOS (exit -9) and then fails; it never passes unchecked.
/// Add it here when that happens.
const XTASK_STARTERS: &[&str] = &[
  "scripts/check_mbt_gate.py",
  "scripts/check_mbt_gate.py --io-adaptor",
  "scripts/check_mbt_gate_test.py",
  "scripts/check_mbt_gate_traces_test.py",
  "scripts/check_pr_entry_test.py",
  "scripts/check_workflows_test.py",
  "scripts/mbt_test_selection_test.py",
  "scripts/quint_pr_changed_test.py",
  "scripts/select_fast_gates_closure_test.py",
  "scripts/workflow_triggers_test.py",
];

/// Tasks other than the Python tests that a light run leaves to CI (#2363).
const HEAVY_TASKS: &[&str] =
  &["xtask public-api-coverage", "ledger-scala-cases reads pekko/ as the Python scanner did"];

/// One executable fast-gate command parsed from the tab-separated manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct GateTask {
  pub(crate) gate:     String,
  pub(crate) label:    String,
  pub(crate) command:  Vec<String>,
  pub(crate) weight:   u32,
  pub(crate) resource: Option<&'static str>,
}

impl GateTask {
  /// Whether a light run keeps the task whatever the change is.
  pub(crate) fn is_light(&self) -> bool {
    let file = self.label.rsplit('/').next().unwrap_or(&self.label);
    let python_test = file.ends_with("_test.py") || file.starts_with("test_") && file.ends_with(".py");
    !python_test && !HEAVY_TASKS.contains(&self.label.as_str())
  }
}

pub(crate) fn task_weight(label: &str) -> u32 {
  TASK_WEIGHTS.iter().find(|(name, _)| *name == label).map_or(1, |(_, weight)| *weight)
}

/// The resource a task holds alone. On macOS every `cargo run` replaces `target/debug/xtask`, and the
/// system policy kills a start of the binary in that moment (exit -9), so `xtask_is_replaced` makes
/// every task that starts it wait for the others (#2363).
pub(crate) fn task_resource(label: &str, program: &str, xtask_is_replaced: bool) -> Option<&'static str> {
  let starts_xtask = matches!(program, "cargo" | "makers") || XTASK_STARTERS.contains(&label);
  let builds_syn_check = SYN_CHECK_TASKS.contains(&label);
  if CARGO_TASKS.contains(&label) || xtask_is_replaced && (starts_xtask || builds_syn_check) {
    Some("cargo")
  } else if builds_syn_check {
    Some("syn-check")
  } else {
    None
  }
}

pub(crate) fn forwards_pass_warnings(label: &str) -> bool {
  PASS_WARNING_TASKS.contains(&label)
}

/// Parses tab-separated `<gate>\t<label>\t<arg1>[\t<arg2>...]` lines into `GateTask` entries.
pub(crate) fn parse_tasks(text: &str) -> Result<Vec<GateTask>, String> {
  let mut tasks = Vec::new();
  for (idx, raw_line) in text.lines().enumerate() {
    let line_no = idx + 1;
    if raw_line.trim().is_empty() {
      continue;
    }
    let parts: Vec<&str> = raw_line.split('\t').collect();
    if parts.len() < 3 || parts[0].is_empty() || parts[1].is_empty() || parts[2].is_empty() {
      return Err(format!("invalid task manifest line {line_no}: expected gate, label, and command"));
    }
    let gate = parts[0].to_owned();
    let label = parts[1].to_owned();
    let command: Vec<String> = parts[2..].iter().map(|part| (*part).to_owned()).collect();
    let weight = task_weight(&label);
    let resource = task_resource(&label, &command[0], cfg!(target_os = "macos"));
    tasks.push(GateTask { gate, label, command, weight, resource });
  }
  Ok(tasks)
}

/// Orders tasks by descending LPT weight, preserving input order on ties.
pub(crate) fn order_lpt(tasks: Vec<GateTask>) -> Vec<GateTask> {
  let mut indexed: Vec<(usize, GateTask)> = tasks.into_iter().enumerate().collect();
  indexed.sort_by(|(idx_a, task_a), (idx_b, task_b)| task_b.weight.cmp(&task_a.weight).then_with(|| idx_a.cmp(idx_b)));
  indexed.into_iter().map(|(_, task)| task).collect()
}
