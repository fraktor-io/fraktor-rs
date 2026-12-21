// SPDX-License-Identifier: Apache-2.0
//! Output decision of one Merge Queue concurrency control cycle.

use crate::Action;

/// Output of one control cycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decision {
  /// Clamped desired concurrency derived from online runners.
  pub desired: u32,
  /// Chosen control action.
  pub action: Action,
  /// Persisted consecutive scale-up streak after this observation.
  pub next_up_streak: u32,
}

impl Decision {
  /// Prevents non-scheduled runs (such as event-driven `workflow_run` or manual
  /// `workflow_dispatch`) from advancing `up_streak` or firing `ScaleUp`, while preserving
  /// immediate safety `ScaleDown` and steady-state `NoOp`.
  pub const fn apply_schedule_gate(self, prev_streak: u32, is_scheduled: bool) -> Self {
    if is_scheduled {
      return self;
    }
    match self.action {
      | Action::ScaleUp { .. } | Action::HoldForScaleUp { .. } => Self {
        desired: self.desired,
        action: Action::HoldForScaleUp { next_streak: prev_streak },
        next_up_streak: prev_streak,
      },
      | Action::ScaleDown { .. } | Action::NoOp => self,
    }
  }
}
