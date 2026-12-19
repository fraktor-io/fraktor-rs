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
  /// A `boundary` or `impl` spec has an external replay through public API, which proves
  /// `interface`.
  KindUnderstated,
  /// The `impl` spec of a contract pair observes, asserts or compares no state variable its
  /// contract does not.
  PairUndistinguished,
  /// The invariant of the contract of a pair reads a state variable of its `impl` spec.
  ContractInvariantReadsImpl,
}
