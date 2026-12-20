// SPDX-License-Identifier: Apache-2.0
/// Where a positive replay compiles.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Host {
  /// Its own test crate, where `rustc` admits only `pub`, reachable items of other crates.
  External,
  /// Under `src/` of the crate it tests, where it can name anything.
  InCrate,
}
