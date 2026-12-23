// SPDX-License-Identifier: Apache-2.0
//! Control action emitted by the Merge Queue concurrency hysteresis state machine.

/// Control action emitted by the asymmetric hysteresis state machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
  /// Drop to `target` in one step (`desired < current`).
  ScaleDown { target: u32 },
  /// Smooth `+1` step up to `target` after reaching `scale_up_threshold`.
  ScaleUp { target: u32 },
  /// Damped wait while accumulating consecutive scale-up observations; does not mutate ruleset.
  HoldForScaleUp { next_streak: u32 },
  /// Steady state (`desired == current`); does not mutate ruleset.
  NoOp,
}

impl Action {
  /// Whether this action requires updating the GitHub Merge Queue ruleset.
  pub const fn mutates_ruleset(self) -> bool {
    match self {
      | Self::ScaleDown { .. } | Self::ScaleUp { .. } => true,
      | Self::HoldForScaleUp { .. } | Self::NoOp => false,
    }
  }

  /// Target concurrency carried by a mutating action, or `None` for non-mutating actions.
  pub const fn target(self) -> Option<u32> {
    match self {
      | Self::ScaleDown { target } | Self::ScaleUp { target } => Some(target),
      | Self::HoldForScaleUp { .. } | Self::NoOp => None,
    }
  }
}
