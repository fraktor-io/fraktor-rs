// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Whether the Node report and the headless Chrome report of the browser Wasm prototype agree
//! (#1718).

/// Facts about the report one runtime printed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Report {
  /// Every field the verdict reads is there with its type: `ok`, `artifactSha256`, `openTimers`,
  /// `pendingPumps`, and the pongs and ticks of each generation. A runner that failed early
  /// prints only `ok: false` and an error, so its report is incomplete.
  pub complete:      bool,
  /// `ok` is `true`: every check of the scenario held.
  pub ok:            bool,
  /// `openTimers` is 0: the host holds no timer at the end.
  pub timers_closed: bool,
  /// `pendingPumps` is 0: the host owes no pump at the end.
  pub pumps_drained: bool,
}

/// Facts about the two reports together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pair {
  pub node:          Report,
  /// Headless Chrome ran and left a report. Without a Chrome binary only Node runs, and the run
  /// can never pass.
  pub browser_run:   bool,
  pub browser:       Report,
  /// Both reports name the same artifact SHA-256, so both runtimes ran the same bytes.
  pub same_artifact: bool,
  /// Both reports list the same generations with equal pongs and ticks, as [`same_counts`]
  /// compares them.
  pub same_counts:   bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// Both runtimes ran the same artifact to the same end.
  Agree,
  Incomplete,
  Failed,
  DigestMismatch,
  OpenTimers,
  PendingPumps,
  CountMismatch,
  /// Node passed, but headless Chrome did not run.
  BrowserNotRun,
}

/// The two reports agree only when Chrome ran, both reports are complete and passed, name the same
/// artifact, leave no timer and no pump behind, and count the same pongs and ticks. When Chrome did
/// not run, the Node report alone decides, and it never agrees.
pub fn verdict(pair: Pair) -> Verdict {
  if !pair.browser_run {
    return alone(pair.node);
  }
  both(pair)
}

/// The Node report alone: what it lacks first, else that Chrome did not run.
pub fn alone(node: Report) -> Verdict {
  if !node.complete {
    return Verdict::Incomplete;
  }
  if !node.ok {
    return Verdict::Failed;
  }
  if !node.timers_closed {
    return Verdict::OpenTimers;
  }
  if !node.pumps_drained {
    return Verdict::PendingPumps;
  }
  Verdict::BrowserNotRun
}

fn both(pair: Pair) -> Verdict {
  if !pair.node.complete || !pair.browser.complete {
    return Verdict::Incomplete;
  }
  if !pair.node.ok || !pair.browser.ok {
    return Verdict::Failed;
  }
  if !pair.same_artifact {
    return Verdict::DigestMismatch;
  }
  if !pair.node.timers_closed || !pair.browser.timers_closed {
    return Verdict::OpenTimers;
  }
  if !pair.node.pumps_drained || !pair.browser.pumps_drained {
    return Verdict::PendingPumps;
  }
  if !pair.same_counts {
    return Verdict::CountMismatch;
  }
  Verdict::Agree
}

impl Verdict {
  /// Stable code printed by the CLI and named by the Quint spec.
  pub fn code(self) -> &'static str {
    match self {
      | Verdict::Agree => "agree",
      | Verdict::Incomplete => "incomplete",
      | Verdict::Failed => "failed",
      | Verdict::DigestMismatch => "digest-mismatch",
      | Verdict::OpenTimers => "open-timers",
      | Verdict::PendingPumps => "pending-pumps",
      | Verdict::CountMismatch => "count-mismatch",
      | Verdict::BrowserNotRun => "browser-not-run",
    }
  }
}

/// What one generation delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Generation {
  pub pongs: u64,
  pub ticks: u64,
}

/// Both runtimes ran the same generations, and each delivered the same pongs and ticks.
pub fn same_counts(node: &[Generation], browser: &[Generation]) -> bool {
  node == browser
}
