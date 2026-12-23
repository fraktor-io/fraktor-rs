// SPDX-License-Identifier: Apache-2.0
//! Output decision of one Merge Queue concurrency control cycle.

use crate::{Action, Cycle};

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
  /// Gates scale-up progress on `allow_scale_up`, while preserving `ScaleDown` and
  /// steady-state `NoOp` (#2118, #2176).
  ///
  /// When `allow_scale_up` is `false` (for example during a rapid non-scheduled burst before the
  /// scale-up cooldown has elapsed), `ScaleUp` and `HoldForScaleUp` hold `prev_streak` unchanged
  /// without mutating the ruleset.
  pub const fn apply_scale_up_gate(self, prev_streak: u32, allow_scale_up: bool) -> Self {
    if allow_scale_up {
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

  /// Ends the cycle with this decision, except that a `ScaleDown` on counts that do not yet span
  /// the window asks for another count (#2494).
  pub const fn confirm_scale_down(self, window_passed: bool) -> Cycle {
    match self.action {
      | Action::ScaleDown { .. } if !window_passed => Cycle::Recount,
      | _ => Cycle::Decided(self),
    }
  }
}
