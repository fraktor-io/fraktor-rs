// SPDX-License-Identifier: Apache-2.0

//! Protocol for the typed scheduler example actor.

use std::time::Duration;

/// Command handled by the typed tick actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickCommand {
  /// Records a labelled tick at the current clock timestamp.
  Label(&'static str),
  /// Schedules a one-off `Label` to itself via `ActorContext::schedule_once`.
  ScheduleSelfOnce {
    /// Delay before the message is delivered.
    delay: Duration,
    /// Label to record when the message arrives.
    label: &'static str,
  },
}
