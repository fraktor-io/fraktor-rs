// SPDX-License-Identifier: Apache-2.0

//! Message told to an actor on the other side of an edge session.

use alloc::vec::Vec;

use fraktor_edge_port::EdgeLinkError;

use super::EdgeActorId;

const TARGET_BYTES: usize = 4;

/// Serialized message together with the actor it is addressed to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeMessage {
  target: EdgeActorId,
  payload: Vec<u8>,
}

impl EdgeMessage {
  /// Addresses the serialized message `payload` to `target`.
  #[must_use]
  pub const fn new(target: EdgeActorId, payload: Vec<u8>) -> Self {
    Self { target, payload }
  }

  /// Returns the actor the message is addressed to.
  #[must_use]
  pub const fn target(&self) -> EdgeActorId {
    self.target
  }

  /// Returns the serialized message.
  #[must_use]
  pub fn payload(&self) -> &[u8] {
    &self.payload
  }

  pub(crate) fn encoded_len(&self) -> usize {
    TARGET_BYTES + self.payload.len()
  }

  pub(crate) fn encode(&self) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(self.encoded_len());
    bytes.extend_from_slice(&self.target.value().to_be_bytes());
    bytes.extend_from_slice(&self.payload);
    bytes
  }

  pub(crate) fn decode(bytes: &[u8]) -> Result<Self, EdgeLinkError> {
    let (target, payload) = bytes.split_first_chunk::<TARGET_BYTES>().ok_or(EdgeLinkError::MalformedFrame)?;
    Ok(Self::new(EdgeActorId::new(u32::from_be_bytes(*target)), payload.to_vec()))
  }
}
