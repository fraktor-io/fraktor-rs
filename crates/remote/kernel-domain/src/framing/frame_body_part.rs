// SPDX-License-Identifier: Apache-2.0

//! How much of a frame body is read at once, and how large its buffer becomes (#3165).

/// The part of the bytes at hand that belongs to a frame body, and the buffer that holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameBodyPart {
  taken: usize,
  capacity: usize,
}

impl FrameBodyPart {
  /// Takes what is missing of a body of `declared` bytes from `available` bytes.
  ///
  /// `buffered` bytes of the body are in a buffer of `capacity` bytes. A buffer that is too small
  /// at most doubles, unless the bytes at hand need more, and never grows beyond the frame, so a
  /// declared length alone allocates nothing.
  #[must_use]
  pub const fn next(declared: usize, buffered: usize, capacity: usize, available: usize) -> Self {
    let missing = declared.saturating_sub(buffered);
    let taken = if available < missing { available } else { missing };
    let received = buffered + taken;
    if received <= capacity {
      return Self { taken, capacity };
    }
    let doubled = if capacity > declared / 2 { declared } else { capacity * 2 };
    let grown = if received > doubled { received } else { doubled };
    Self { taken, capacity: grown }
  }

  /// How many of the bytes at hand belong to the body.
  #[must_use]
  pub const fn taken(self) -> usize {
    self.taken
  }

  /// The capacity the buffer needs before the taken bytes are added.
  #[must_use]
  pub const fn capacity(self) -> usize {
    self.capacity
  }
}
