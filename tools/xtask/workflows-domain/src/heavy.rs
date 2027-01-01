// SPDX-License-Identifier: Apache-2.0
//! Whether `heavy-dispatch.yml` starts the hourly heavy run of main (#1349, #1558). GitHub
//! delivers this repository's cron late and rarely, so a completed Main Smoke run asks this
//! instead.

mod hourly_runs;
mod hourly_verdicts;
mod last_heavy_run;
mod last_outcome;

pub use hourly_runs::HourlyRuns;
pub use hourly_verdicts::HourlyVerdicts;
pub use last_heavy_run::LastHeavyRun;
pub use last_outcome::LastOutcome;

/// Minutes that must pass after the last scheduled heavy run started before the next one
/// (`MIN_HEAVY_INTERVAL_MINUTES - HEAVY_DISPATCH_SLACK_MINUTES` = 175, #2173, #2189).
pub const HEAVY_INTERVAL_MINUTES: u64 =
  (crate::cadence::MIN_HEAVY_INTERVAL_MINUTES - crate::cadence::HEAVY_DISPATCH_SLACK_MINUTES) as u64;

/// Whether `minutes` since the last run started reach `HEAVY_INTERVAL_MINUTES`.
pub fn interval_elapsed(minutes: u64) -> bool {
  minutes >= HEAVY_INTERVAL_MINUTES
}

/// Minutes since the start of a workflow's last run after which it starts although pull request CI
/// is busy: 12 hours (owner decision of 2027-01-01). Without this limit a busy evening could hold
/// back the checks of main without end.
pub const HEAVY_OVERDUE_MINUTES: u64 = 12 * 60;

/// Whether `minutes` since the last run started reach `HEAVY_OVERDUE_MINUTES`.
pub fn overdue(minutes: u64) -> bool {
  minutes >= HEAVY_OVERDUE_MINUTES
}

/// A first run is always due. After that, a run is due once the interval has passed, nothing is
/// still running, and main has moved or the last run on this head failed.
pub fn heavy_run_due(last: Option<LastHeavyRun>) -> bool {
  match last {
    | None => true,
    | Some(last) => {
      interval_elapsed(last.minutes)
        && match (last.outcome, last.same_head) {
          | (LastOutcome::Running, _) => false,
          | (LastOutcome::Failed, _) | (LastOutcome::Succeeded, false) => true,
          | (LastOutcome::Succeeded, true) => false,
        }
    },
  }
}
