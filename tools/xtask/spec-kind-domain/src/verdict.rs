// SPDX-License-Identifier: Apache-2.0
/// The decision on one replay, one header or one sign of a spec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
  Allowed,
  /// An `interface` spec has a positive replay under `src/`.
  InterfaceReplayInCrate,
  /// An `interface` spec has an external replay that names a package other than a library crate.
  InterfaceReplayOffSurface,
  /// An `interface` spec is replayed through `test_support`.
  HiddenItem,
  /// A `boundary` spec holds no contract that is checked.
  NoContractForm,
  /// An `impl` spec keeps no contract.
  NoContractAbove,
  /// An `interface` spec has a state variable that no replay names.
  StateNotSeen,
  /// An `interface` spec cites no line of Pekko.
  NoPekkoLines,
  /// An `interface` spec states a difference from Pekko, and none is approved.
  CautionNotApproved,
  /// A spec has no `// spec-kind:` header.
  KindUndeclared,
  /// The header of a spec names no kind, or there are several headers.
  KindUnreadable,
}
