// SPDX-License-Identifier: Apache-2.0
/// The remediation printed under a rejection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Remedy {
  /// Move the replay to an external test crate that uses public API only.
  MoveReplayOutOfCrate,
  /// Replay through library crates only.
  ReplayThroughLibraries,
  /// Add a `// spec-kind:` header to the file.
  DeclareKind,
  /// Declare the kind the replays prove, `interface`.
  DeclareInterface,
  /// Keep a test-support crate unpublished, a dev-dependency only, and free of library crates.
  KeepTestSupportApart,
  /// Keep the mechanism's own state in the `impl` spec and its replay, out of the contract.
  SeparateObservations,
  /// State the contract's invariant over what a user observes, and the mechanism's in the `impl`
  /// spec.
  InvariantOverContractState,
  /// State an invariant over the contract's own state variables.
  ConstrainContractState,
  /// Declare the pair in both headers.
  DeclarePairBothWays,
  /// Name an existing counterpart, or remove the line.
  NameAnExistingCounterpart,
  /// Pair an `interface` contract with an `impl` mechanism.
  PairInterfaceWithImpl,
}
