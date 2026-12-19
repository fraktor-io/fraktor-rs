// SPDX-License-Identifier: Apache-2.0
/// Whether a state variable the `impl` spec of a pair observes is also observed by its contract.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Seen {
  /// The contract observes it too, as it may for a shared driving action or a rollback check.
  Shared,
  /// Only the `impl` spec observes it: state of the mechanism behind the contract.
  Own,
}
