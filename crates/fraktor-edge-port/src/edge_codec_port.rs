// SPDX-License-Identifier: Apache-2.0

//! Wire codec port trait for encoding and decoding [`crate::frame::EdgeFrame`].

use alloc::vec::Vec;

use crate::{frame::EdgeFrame, EdgeLinkError};

/// Wire encoder and decoder for [`EdgeFrame`] envelopes.
pub trait EdgeCodecPort {
  /// Encodes `frame` into `out`.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError`] when `frame` cannot be serialized within limits.
  fn encode(&self, frame: &EdgeFrame, out: &mut Vec<u8>) -> Result<(), EdgeLinkError>;

  /// Decodes a single [`EdgeFrame`] from `bytes`.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::MalformedFrame`] when `bytes` does not form a valid frame.
  fn decode(&self, bytes: &[u8]) -> Result<EdgeFrame, EdgeLinkError>;
}
