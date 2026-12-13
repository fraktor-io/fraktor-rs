// SPDX-License-Identifier: Apache-2.0

//! One of two crates with the same declaration as the marker that each
//! invocation of `define_execution_host!` defines, `static PROVIDER: u8 = 0;`.
//! The `marker_probe` binary compares the two addresses: equal addresses mean
//! the linker folded two identical statics into one (for example MSVC's
//! `/OPT:ICF`), and then two invocations' markers would compare equal.
//!
//! `twin` is the positive control: the two crates define the same function
//! body, which identical code folding merges when it is in effect. A probe
//! whose functions stay apart says nothing about the statics.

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
