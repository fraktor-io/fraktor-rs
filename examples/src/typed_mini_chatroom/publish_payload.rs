// SPDX-License-Identifier: Apache-2.0

//! Payload of [`super::RoomCommand::PublishSessionMessage`].

/// Private payload preventing external callers from constructing
/// [`super::RoomCommand::PublishSessionMessage`].
#[derive(Debug)]
pub struct PublishPayload {
  pub(super) screen_name: String,
  pub(super) message: String,
}
