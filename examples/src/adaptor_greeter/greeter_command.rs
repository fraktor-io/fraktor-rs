// SPDX-License-Identifier: Apache-2.0

//! Commands handled by [`super::AdaptorGreeterActor`].

/// Commands handled by [`super::AdaptorGreeterActor`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GreeterCommand {
  /// Records a greeting delivered via fire-and-forget `tell`.
  RecordHello(String),
  /// Requests a greeting reply via `ask` that includes the recorded greeting count.
  AskGreeting(String),
}
