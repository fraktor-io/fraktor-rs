// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "split_mix64_test.rs"]
mod tests;

/// Deterministic 64-bit SplitMix64 pseudo-random number generator for fixed-seed tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  /// Creates a generator initialized with the given 64-bit seed.
  #[must_use]
  pub const fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  /// Returns the current internal 64-bit state.
  #[must_use]
  pub const fn state(&self) -> u64 {
    self.state
  }

  /// Advances the generator and returns the next 64-bit pseudo-random word.
  #[must_use]
  pub fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  /// Returns the next 32-bit pseudo-random integer.
  #[must_use]
  pub fn next_u32(&mut self) -> u32 {
    (self.next_u64() >> 32) as u32
  }

  /// Returns the next pseudo-random byte.
  #[must_use]
  pub fn next_u8(&mut self) -> u8 {
    (self.next_u64() >> 56) as u8
  }

  /// Returns a pseudo-random boolean.
  #[must_use]
  pub fn next_bool(&mut self) -> bool {
    self.next_u64() & 1 == 1
  }

  /// Returns an unbiased pseudo-random integer in `0..upper_exclusive`.
  ///
  /// # Panics
  ///
  /// Panics if `upper_exclusive` is zero.
  #[must_use]
  pub fn next_u64_below(&mut self, upper_exclusive: u64) -> u64 {
    assert!(upper_exclusive > 0, "upper_exclusive must be non-zero");
    let threshold = upper_exclusive.wrapping_neg() % upper_exclusive;
    loop {
      let candidate = self.next_u64();
      if candidate >= threshold {
        return candidate % upper_exclusive;
      }
    }
  }

  /// Returns an unbiased pseudo-random index in `0..upper_exclusive`.
  ///
  /// # Panics
  ///
  /// Panics if `upper_exclusive` is zero or exceeds `u64::MAX`.
  #[must_use]
  pub fn next_usize(&mut self, upper_exclusive: usize) -> usize {
    assert!(upper_exclusive > 0, "upper_exclusive must be non-zero");
    let bound = u64::try_from(upper_exclusive).expect("upper_exclusive fits in u64");
    usize::try_from(self.next_u64_below(bound)).expect("generated value fits in usize")
  }

  /// Returns an unbiased pseudo-random `u64` in `min_inclusive..=max_inclusive`.
  ///
  /// # Panics
  ///
  /// Panics if `min_inclusive > max_inclusive`.
  #[must_use]
  pub fn next_range_u64(&mut self, min_inclusive: u64, max_inclusive: u64) -> u64 {
    assert!(min_inclusive <= max_inclusive, "min_inclusive must be <= max_inclusive");
    let span = max_inclusive - min_inclusive;
    if span == u64::MAX {
      return self.next_u64();
    }
    min_inclusive + self.next_u64_below(span + 1)
  }

  /// Returns an unbiased pseudo-random `i64` in `min_inclusive..=max_inclusive`.
  ///
  /// # Panics
  ///
  /// Panics if `min_inclusive > max_inclusive`.
  #[must_use]
  pub fn next_range_i64(&mut self, min_inclusive: i64, max_inclusive: i64) -> i64 {
    assert!(min_inclusive <= max_inclusive, "min_inclusive must be <= max_inclusive");
    let span = max_inclusive.abs_diff(min_inclusive);
    if span == u64::MAX {
      return self.next_u64() as i64;
    }
    let offset = self.next_u64_below(span + 1);
    min_inclusive.wrapping_add_unsigned(offset)
  }

  /// Returns `true` with probability `percent / 100` (clamped to `0..=100`).
  #[must_use]
  pub fn chance_percent(&mut self, percent: u64) -> bool {
    if percent >= 100 {
      return true;
    }
    if percent == 0 {
      return false;
    }
    self.next_u64_below(100) < percent
  }

  /// Generates a vector of `len` pseudo-random bytes.
  #[must_use]
  pub fn next_bytes(&mut self, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
      out.push(self.next_u8());
    }
    out
  }

  /// Picks a uniformly chosen element from `items`, or `None` when empty.
  #[must_use]
  pub fn choose<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
    if items.is_empty() {
      return None;
    }
    let index = self.next_usize(items.len());
    items.get(index)
  }

  /// Derives an independent child generator from the next word of this stream.
  #[must_use]
  pub fn split(&mut self) -> Self {
    Self::new(self.next_u64())
  }
}
