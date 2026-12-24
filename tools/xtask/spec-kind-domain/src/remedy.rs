// SPDX-License-Identifier: Apache-2.0
/// The remediation printed under a rejection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Remedy {
  /// Move the replay to an external test crate that uses public API only.
  MoveReplayOutOfCrate,
  /// Replay through library crates only.
  ReplayThroughLibraries,
  /// Drive the subject without `test_support`.
  ReplayWithoutHiddenItems,
  /// Give the internal specification a contract that is checked.
  StateContract,
  /// Tie the internal model to the contract it has to keep.
  KeepContract,
  /// Leave what no user can see to an internal spec.
  SplitInternals,
  /// Cite the Pekko source.
  CitePekko,
  /// Take the difference to the owner.
  AskOwner,
  /// Write one `// spec-kind:` header.
  DeclareKind,
}
