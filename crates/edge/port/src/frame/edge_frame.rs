// SPDX-License-Identifier: Apache-2.0

//! Wire envelope frame for `fraktor-edge`.

use alloc::vec::Vec;

use super::EdgeFrameKind;

/// Framed message exchanged across an [`crate::EdgeLinkPort`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeFrame {
  seq: u32,
  kind: EdgeFrameKind,
  payload: Vec<u8>,
}

impl EdgeFrame {
  /// Creates a new wire frame with the given sequence number, kind, and payload bytes.
  #[must_use]
  pub const fn new(seq: u32, kind: EdgeFrameKind, payload: Vec<u8>) -> Self {
    Self { seq, kind, payload }
  }

  /// Returns the monotonic frame sequence number.
  #[must_use]
  pub const fn seq(&self) -> u32 {
    self.seq
  }

  /// Returns the frame kind discriminant.
  #[must_use]
  pub const fn kind(&self) -> EdgeFrameKind {
    self.kind
  }

  /// Returns the raw frame payload slice.
  #[must_use]
  pub fn payload(&self) -> &[u8] {
    &self.payload
  }
}
