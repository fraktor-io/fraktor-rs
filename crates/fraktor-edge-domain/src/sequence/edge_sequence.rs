// SPDX-License-Identifier: Apache-2.0

//! Wrapping frame sequence number.

/// Sequence number of an edge frame, ordered on the wrapping 32-bit circle.
///
/// Two numbers are comparable while they are less than half the circle apart, so a link that
/// outlives 2^32 frames keeps working.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EdgeSequence(u32);

impl EdgeSequence {
  /// Wraps the sequence number carried by a frame.
  #[must_use]
  pub const fn new(value: u32) -> Self {
    Self(value)
  }

  /// Returns the number to write into a frame.
  #[must_use]
  pub const fn value(self) -> u32 {
    self.0
  }

  /// Returns the number of the frame after this one, wrapping past [`u32::MAX`] to zero.
  #[must_use]
  pub const fn successor(self) -> Self {
    Self(self.0.wrapping_add(1))
  }

  /// Returns `true` when `self` was assigned after `other`.
  #[must_use]
  pub const fn is_newer_than(self, other: Self) -> bool {
    let distance = self.0.wrapping_sub(other.0);
    distance != 0 && distance < 0x8000_0000
  }
}
