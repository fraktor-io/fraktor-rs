// SPDX-License-Identifier: Apache-2.0
/// The decision on one replay or one spec header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
  Allowed,
  /// An `interface` spec has a positive replay under `src/`.
  InterfaceReplayInCrate,
  /// An `interface` spec has an external replay that names a package other than a library crate.
  InterfaceReplayOffSurface,
  /// A spec has no `// spec-kind:` header.
  KindUndeclared,
}
