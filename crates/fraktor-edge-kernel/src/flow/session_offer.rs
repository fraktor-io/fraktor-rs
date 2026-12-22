// SPDX-License-Identifier: Apache-2.0

//! Payload of the `Handshake` and `HandshakeAck` frames.

use alloc::vec::Vec;

use fraktor_edge_port::EdgeLinkError;

/// What one end offers to the other when a session opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SessionOffer {
  /// Most credits this end can hold or grant. The session uses the smaller of both ends' values.
  pub(crate) capacity: u16,
  /// Messages this end can receive now, which is less than the capacity while messages from an
  /// earlier link still wait to be drained.
  pub(crate) window: u16,
}

impl SessionOffer {
  pub(crate) fn encode(self) -> Vec<u8> {
    [self.capacity.to_be_bytes(), self.window.to_be_bytes()].concat()
  }

  pub(crate) fn decode(bytes: &[u8]) -> Result<Self, EdgeLinkError> {
    match bytes {
      | [c0, c1, w0, w1] => {
        Ok(Self { capacity: u16::from_be_bytes([*c0, *c1]), window: u16::from_be_bytes([*w0, *w1]) })
      },
      | _ => Err(EdgeLinkError::MalformedFrame),
    }
  }
}
