// SPDX-License-Identifier: Apache-2.0

//! Reply returned by [`super::AdaptorGreeterActor`].

/// Reply returned by [`super::AdaptorGreeterActor`] for [`super::GreeterCommand::AskGreeting`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GreeterReply {
  /// Last greeting recorded via `tell`.
  pub last_hello: String,
  /// Greeting generated for the `ask` request.
  pub greeting: String,
}
