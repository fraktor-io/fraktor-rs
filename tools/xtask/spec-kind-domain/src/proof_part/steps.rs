// SPDX-License-Identifier: Apache-2.0
/// The number of steps in a field of a registration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Steps {
  /// The entry has no such field.
  Absent,
  /// The number 1.
  One,
  /// Any other value, whatever its type.
  Other,
}
