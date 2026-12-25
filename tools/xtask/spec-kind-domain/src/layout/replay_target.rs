// SPDX-License-Identifier: Apache-2.0
/// Classification of the positive MBT replay target crates for a spec relative to its containing
/// crate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayTarget {
  /// Zero or more than one distinct positive replay target crates.
  NoneOrMultiple,
  /// Single positive replay target crate resolves to the spec's own crate directory.
  SameCrate,
  /// Single positive replay target crate resolves to the sibling `crates/<group>/bundle` of a
  /// `crates/<group>/kernel` crate.
  SiblingBundle,
  /// Single positive replay target crate resolves to a different product crate directory.
  OtherProductCrate,
  /// Single positive replay target crate is not a known workspace product crate.
  UnknownCrate,
}
