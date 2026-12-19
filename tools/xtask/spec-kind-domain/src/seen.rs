// SPDX-License-Identifier: Apache-2.0
/// Whether a state variable one spec of a pair observes is also a state variable of the other.
/// Each decision says which side it takes the variables of: `pair_verdict` the `impl` spec's, with
/// `Shared` for those the contract observes too; `contract_invariant_verdict` the contract
/// invariant's names, with `Shared` for those that are state variables of the `impl` spec; and
/// `contract_invariant_scope` the same names, with `Own` for those that are state variables of the
/// contract. A variable both specs declare is therefore `Shared` for the second rule and `Own` for
/// the third.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Seen {
  /// The other spec has it too, as it may for a shared driving action or a rollback check.
  Shared,
  /// Only this spec has it.
  Own,
}
