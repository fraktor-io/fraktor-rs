// SPDX-License-Identifier: Apache-2.0
//! Strict ratchet shared by directory and prefix counts.
#![no_std]

use core::iter;

/// Maximum direct leaves without a directory lock.
pub const FLAT_LIMIT: u32 = 20;
/// Six or more leaves with a common prefix require a lock.
pub const PREFIX_LIMIT: u32 = 5;

/// A lock must track the exact excess. Shrinking requires tightening or deleting it.
pub fn rejects(count: u32, limit: u32, locked: Option<u32>) -> bool {
  match locked {
    | None => count > limit,
    | Some(cap) => count <= limit || count != cap,
  }
}

/// Metric keys contributed by one direct Rust file. The dash denotes the whole directory.
pub fn contributions(stem: &str, test_or_output: bool, module_root: bool) -> impl Iterator<Item = &str> {
  let leaf = !test_or_output && !module_root && stem != "mod";
  let prefixes = stem.match_indices('_').filter(|(end, _)| *end > 0).map(|(end, _)| &stem[..end]);
  iter::once("-").chain(prefixes).filter(move |_| leaf)
}
