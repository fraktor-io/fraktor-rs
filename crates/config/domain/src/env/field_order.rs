// SPDX-License-Identifier: Apache-2.0

//! Field visitation order for environment lookups in config 1.4.9.

/// A child can disappear before the first read of its path. The published jar resolves fields
/// by the low bits of the folded string hash, with four bits through twelve entries and one
/// more bit at each doubling of that capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldOrder;

impl FieldOrder {
  /// Adds one UTF-16 code unit to the base-31 polynomial, starting at zero.
  #[must_use]
  pub const fn extend(hash: u32, unit: u16) -> u32 {
    hash.wrapping_mul(31).wrapping_add(unit as u32)
  }

  /// The low bits that distinguish fields in an object of this size.
  #[must_use]
  pub const fn mask(fields: usize) -> u32 {
    if fields == 0 {
      return 15;
    }
    let mut groups = (fields - 1) / 12;
    let mut mask = 15_u32;
    while groups > 0 {
      mask = mask.wrapping_mul(2).wrapping_add(1);
      groups /= 2;
    }
    mask
  }

  /// The visitation rank within the object. The upper half of the hash contributes to the low bits.
  #[must_use]
  pub const fn rank(hash: u32, mask: u32) -> u32 {
    (hash ^ (hash >> 16)) & mask
  }
}
