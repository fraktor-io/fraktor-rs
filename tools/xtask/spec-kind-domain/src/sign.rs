// SPDX-License-Identifier: Apache-2.0
/// What the text of a spec or of its replays shows, whatever kind the spec declares.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Sign {
  /// A positive replay uses `test_support`.
  HiddenItem,
  /// No positive replay names one of the state variables.
  StateNotSeen,
  /// The text cites no line of Pekko.
  NoPekkoLines,
  /// The text states a difference from Pekko.
  Caution,
  /// A `boundary` spec holds no contract that is checked, an `impl` spec keeps none.
  NoContract,
}
