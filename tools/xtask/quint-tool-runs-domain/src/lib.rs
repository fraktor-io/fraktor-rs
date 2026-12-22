// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Decides which specs under `tools/` have their named runs executed, and whether the runs of one
//! spec count as passed (Refs #2279). The master is `tools/xtask/specs/quint_tool_runs.qnt`.

/// What `quint parse` and `quint test` reported for one spec.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpecRuns {
  /// `quint parse` read the spec.
  pub readable:    bool,
  /// Some module of the spec defines a run.
  pub defines_run: bool,
  /// `quint test` reported every defined run as passed or failed.
  pub all_ran:     bool,
  /// No run failed and every `quint test` exited 0.
  pub none_failed: bool,
}

/// The result of one spec. Only `Passed` lets the check pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  Unreadable,
  NoRun,
  NotExecuted,
  Failed,
  Passed,
}

/// Whether the runs of a spec are executed. A pull request executes those of the specs
/// `select_specs` chose, and those of every spec when it changes quint or the program that runs it
/// (`runner_changed`). Every other event executes those of every spec.
pub fn is_checked(pull_request: bool, runner_changed: bool, selected: bool) -> bool {
  !pull_request || runner_changed || selected
}

/// Judges one spec. A run that quint left out is reported before a run that failed.
pub fn verdict(runs: SpecRuns) -> Verdict {
  if !runs.readable {
    Verdict::Unreadable
  } else if !runs.defines_run {
    Verdict::NoRun
  } else if !runs.all_ran {
    Verdict::NotExecuted
  } else if !runs.none_failed {
    Verdict::Failed
  } else {
    Verdict::Passed
  }
}
