// SPDX-License-Identifier: Apache-2.0
//! Whether `heavy-dispatch.yml` starts the hourly heavy run of main (#1349). GitHub delivers this
//! repository's cron late and rarely, so a completed Main Smoke run asks this instead.

/// Minutes that must pass after the last hourly heavy run started before the next one.
pub const HEAVY_INTERVAL_MINUTES: u64 = 55;

/// The state of the last hourly heavy run of main.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LastOutcome {
  /// Queued or in progress: a new run would only queue behind it on the same pool.
  Running,
  Succeeded,
  /// Failed, cancelled or timed out: the same head runs again.
  Failed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LastHeavyRun {
  /// The last run checked the commit main points at now.
  pub same_head:        bool,
  pub outcome:          LastOutcome,
  /// `HEAVY_INTERVAL_MINUTES` have passed since the last run started.
  pub interval_elapsed: bool,
}

/// Whether `minutes` since the last run started reach `HEAVY_INTERVAL_MINUTES`.
pub fn interval_elapsed(minutes: u64) -> bool {
  minutes >= HEAVY_INTERVAL_MINUTES
}

/// A first run is always due. After that, a run is due once the interval has passed, nothing is
/// still running, and main has moved or the last run on this head failed.
pub fn heavy_run_due(last: Option<LastHeavyRun>) -> bool {
  match last {
    | None => true,
    | Some(last) => {
      last.interval_elapsed
        && match (last.outcome, last.same_head) {
          | (LastOutcome::Running, _) => false,
          | (LastOutcome::Failed, _) | (LastOutcome::Succeeded, false) => true,
          | (LastOutcome::Succeeded, true) => false,
        }
    },
  }
}

/// The last hourly run on `main` observed for each hourly workflow (#1558).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HourlyRuns {
  pub ci:    Option<LastHeavyRun>,
  pub lean:  Option<LastHeavyRun>,
  pub quint: Option<LastHeavyRun>,
}

/// Per-workflow dispatch verdict: each workflow is decided from its own run history alone (#1558).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HourlyVerdicts {
  pub ci:    bool,
  pub lean:  bool,
  pub quint: bool,
}

/// Decides each hourly workflow independently from its own last hourly run on `main` (#1558).
pub fn heavy_runs_due(runs: HourlyRuns) -> HourlyVerdicts {
  HourlyVerdicts { ci: heavy_run_due(runs.ci), lean: heavy_run_due(runs.lean), quint: heavy_run_due(runs.quint) }
}
