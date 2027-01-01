// SPDX-License-Identifier: Apache-2.0
//! Last hourly runs on `main` of the three heavy workflows and the one that a round starts (#1558).

use super::{heavy_run_due, overdue, HourlyVerdicts, LastHeavyRun, LastOutcome};

/// The last hourly run on `main` observed for each hourly workflow (#1558).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HourlyRuns {
  pub ci:    Option<LastHeavyRun>,
  pub lean:  Option<LastHeavyRun>,
  pub quint: Option<LastHeavyRun>,
}

fn running(last: Option<LastHeavyRun>) -> bool {
  match last {
    | None => false,
    | Some(last) => match last.outcome {
      | LastOutcome::Running => true,
      | LastOutcome::Succeeded | LastOutcome::Failed => false,
    },
  }
}

/// How long a workflow that may start now has waited, and `None` for one that may not. Busy pull
/// request CI holds a due run back until it is overdue. A workflow that never ran has waited
/// longest.
fn waited(last: Option<LastHeavyRun>, pr_ci_busy: bool) -> Option<u64> {
  match last {
    | None => Some(u64::MAX),
    | Some(run) => {
      if heavy_run_due(last) && (!pr_ci_busy || overdue(run.minutes)) {
        Some(run.minutes)
      } else {
        None
      }
    },
  }
}

/// Whether the first workflow may start and has waited at least as long as the second.
fn goes_first(first: Option<u64>, second: Option<u64>) -> bool {
  match (first, second) {
    | (None, _) => false,
    | (Some(_), None) => true,
    | (Some(first), Some(second)) => first >= second,
  }
}

impl HourlyRuns {
  /// Starts at most one workflow per round, the one whose last run started first, and none while
  /// another one is running: two of them at once fill the runners that pull requests need.
  pub fn due(self, pr_ci_busy: bool) -> HourlyVerdicts {
    if running(self.ci) || running(self.lean) || running(self.quint) {
      return HourlyVerdicts { ci: false, lean: false, quint: false };
    }
    let waited_ci = waited(self.ci, pr_ci_busy);
    let waited_lean = waited(self.lean, pr_ci_busy);
    let waited_quint = waited(self.quint, pr_ci_busy);
    let ci = goes_first(waited_ci, waited_lean) && goes_first(waited_ci, waited_quint);
    let lean = !ci && goes_first(waited_lean, waited_quint);
    let quint = !ci && !lean && goes_first(waited_quint, None);
    HourlyVerdicts { ci, lean, quint }
  }
}
