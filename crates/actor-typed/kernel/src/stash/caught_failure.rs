// SPDX-License-Identifier: Apache-2.0

//! A failure that was caught and not looked at yet.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::PanicPayload;

/// How a behavior failed: with an error it returned, or with a panic.
///
/// Pekko throws both, and the `catch` of `ActorAdapter.handleMessage`
/// (`ActorAdapter.scala:147`) sees them alike. Here a panic that is not for the
/// one who caught it is raised again with its payload untouched.
pub(crate) enum CaughtFailure {
  /// The error that was returned.
  Returned(ActorError),
  /// The payload of the panic.
  Panicked(PanicPayload),
}

impl CaughtFailure {
  /// Returns the error that was returned or raised, or `None` for a panic with
  /// anything else.
  pub(crate) fn error(&self) -> Option<&ActorError> {
    match self {
      | Self::Returned(error) => Some(error),
      | Self::Panicked(payload) => payload.downcast_ref::<ActorError>(),
    }
  }

  /// Returns the failure as an error, whichever way it came.
  pub(crate) fn into_error(self) -> ActorError {
    match self {
      | Self::Returned(error) => error,
      | Self::Panicked(payload) => ActorError::from_panic_payload(payload),
    }
  }
}
