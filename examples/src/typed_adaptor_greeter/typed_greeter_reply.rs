// SPDX-License-Identifier: Apache-2.0

//! Reply returned by [`super::typed_adaptor_greeter`].

/// Reply returned by [`super::typed_adaptor_greeter`] for [`super::TypedGreeterCommand::AskGreeting`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedGreeterReply {
  /// Last greeting recorded via `tell`.
  pub last_hello: String,
  /// Greeting generated for the `ask` request.
  pub greeting: String,
}
