// SPDX-License-Identifier: Apache-2.0

//! Prints whether two identical marker statics of two crates have the same
//! address after the link (`probe.markers=distinct` or `folded`), and, as the
//! positive control, whether two identical functions of the same crates do
//! (`probe.functions=distinct` or `folded`).

use core::ptr;
use std::hint;
fn main() {
  let a = hint::black_box(marker_probe_a::provider());
  let b = hint::black_box(marker_probe_b::provider());
  let markers = if ptr::eq(a, b) { "folded" } else { "distinct" };
  println!("probe.markers={markers}");
  let twin_a = hint::black_box(marker_probe_a::twin as fn(u32) -> u32);
  let twin_b = hint::black_box(marker_probe_b::twin as fn(u32) -> u32);
  let functions = if twin_a as usize == twin_b as usize { "folded" } else { "distinct" };
  println!("probe.functions={functions}");
  // Calls both, so that neither is removed as unused.
  println!("probe.twins={}", twin_a(1) ^ twin_b(2));
}
