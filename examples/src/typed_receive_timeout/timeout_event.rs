// SPDX-License-Identifier: Apache-2.0

//! Observable events emitted by the typed receive-timeout example actor.

use std::time::Duration;

/// Event emitted to the observer by the typed receive-timeout actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeoutEvent {
  /// Emitted during `Behaviors::setup` with the initial receive timeout.
  Setup(Duration),
  /// Emitted on [`super::TimeoutCommand::Hello`] with the updated receive timeout.
  ReceivedHello(Duration),
  /// Emitted on [`super::TimeoutCommand::Ping`], which resets the active timeout.
  ReceivedPing,
  /// Emitted on [`super::TimeoutCommand::Cancel`] after cancelling the receive timeout.
  TimeoutCancelled,
  /// Emitted when [`super::TimeoutCommand::IdleTimeout`] fires and cancels further timeouts.
  IdleTimeoutFired,
}

impl TimeoutEvent {
  /// Formats the event as a deterministic stdout line for the runnable example.
  #[must_use]
  pub fn format_line(&self) -> String {
    match self {
      | Self::Setup(duration) => format!("setup: timeout={}ms", duration.as_millis()),
      | Self::ReceivedHello(duration) => format!("received: Hello -> timeout={}ms", duration.as_millis()),
      | Self::ReceivedPing => String::from("received: Ping (resets timeout)"),
      | Self::TimeoutCancelled => String::from("received: Cancel -> timeout cancelled"),
      | Self::IdleTimeoutFired => String::from("received: IdleTimeout -> cancelled"),
    }
  }
}
