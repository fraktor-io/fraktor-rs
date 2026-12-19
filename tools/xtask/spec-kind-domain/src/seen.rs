// SPDX-License-Identifier: Apache-2.0
/// Whether a state variable one spec of a pair observes is also a state variable of the other.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Seen {
  /// The other spec has it too, as it may for a shared driving action or a rollback check.
  Shared,
  /// Only this spec has it.
  Own,
}
