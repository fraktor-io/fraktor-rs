// SPDX-License-Identifier: Apache-2.0

//! Payload of [`super::SessionCommand::NotifyClient`].

/// Private payload preventing external callers from constructing
/// [`super::SessionCommand::NotifyClient`].
#[derive(Clone, Debug, PartialEq)]
pub struct NotifyPayload {
  pub(super) screen_name: String,
  pub(super) message: String,
}
