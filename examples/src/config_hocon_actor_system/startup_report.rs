// SPDX-License-Identifier: Apache-2.0

//! What the running actor system shows of its settings.

/// The settings as the actors of the started system see them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartupReport {
  /// The name of the started system.
  pub system_name: String,
  /// Whether the log of an actor accepts INFO events.
  pub info_enabled: bool,
  /// The jobs in the order the workers handled them, such as `a1`.
  pub handled: Vec<String>,
}
