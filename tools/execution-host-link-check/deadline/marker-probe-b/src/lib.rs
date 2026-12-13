// SPDX-License-Identifier: Apache-2.0

//! The other of the two marker probe crates; see `marker-probe-a`.

static PROVIDER: u8 = 0;

/// The address of this crate's marker.
#[inline(never)]
#[must_use]
pub fn provider() -> &'static u8 {
  &PROVIDER
}

/// A function whose body is the same in both probe crates.
#[inline(never)]
#[must_use]
pub fn twin(value: u32) -> u32 {
  value.wrapping_mul(2_654_435_761).rotate_left(7) ^ 0x5bd1_e995
}
