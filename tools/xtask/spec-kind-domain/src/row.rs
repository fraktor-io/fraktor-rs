// SPDX-License-Identifier: Apache-2.0
/// What the list says about a spec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Row {
  Absent,
  /// The path alone.
  Bare,
  /// The path with a reason.
  Reasoned,
  /// A line in no form the command knows.
  Broken,
}
