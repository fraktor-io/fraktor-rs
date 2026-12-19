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
  /// A package declares the test-support role and is published, is a normal or build dependency
  /// of some package, or depends on a library crate under `crates/`.
  TestSupportMisdeclared,
  /// The `impl` spec of a contract pair observes, asserts or compares no state variable its
  /// contract does not.
  PairUndistinguished,
  /// The invariant of the contract of a pair reads a state variable of its `impl` spec.
  ContractInvariantReadsImpl,
  /// The invariant of the contract of a pair reads none of the contract's state variables, so it
  /// constrains nothing (`true`).
  ContractInvariantEmpty,
  /// A spec's `// spec-pair:` names a counterpart that does not name it back.
  PairOneSided,
  /// A spec's `// spec-pair:` names a file that does not exist beside it.
  PairDangling,
  /// A declared pair is not one `interface` spec and one `impl` spec.
  PairKinds,
  /// A `<stem>_contract.qnt` with `<stem>.qnt` beside it, which neither declares as its pair.
  PairUndeclared,
  /// A `<stem>_contract.qnt` with no `<stem>.qnt` beside it and no declared pair.
  PairUnmatched,
}
