// SPDX-License-Identifier: Apache-2.0

/// One target as read from GitHub before each step. `hold` is the `merge-hold` label and `marker`
/// the tool's claim label. `admissible` is `judge` returning `Admit` on the same read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Live {
  pub merged: bool,
  pub admissible: bool,
  pub hold: bool,
  pub marker: bool,
  pub armed: bool,
  pub queued: bool,
  pub line_busy: bool,
}

/// The next step of the claim lifecycle. `Stop` and `Done` end it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
  Claim,
  DisableAutoMerge,
  Dequeue,
  WaitLine,
  Merge,
  Release,
  Stop,
  Done,
}

/// The next action as a pure function of the read state, so a rerun after a crash at any point
/// computes the same step. A hold without the marker is never released.
#[must_use]
pub fn next(live: &Live) -> Action {
  if live.merged {
    return if live.marker { Action::Release } else { Action::Done };
  }
  if !live.admissible {
    return if live.marker { Action::Release } else { Action::Stop };
  }
  if !live.marker {
    return if live.hold { Action::Stop } else { Action::Claim };
  }
  if !live.hold {
    return Action::Release;
  }
  if live.armed {
    Action::DisableAutoMerge
  } else if live.queued {
    Action::Dequeue
  } else if live.line_busy {
    Action::WaitLine
  } else {
    Action::Merge
  }
}
