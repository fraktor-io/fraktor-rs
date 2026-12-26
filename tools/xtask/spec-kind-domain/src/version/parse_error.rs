// SPDX-License-Identifier: Apache-2.0
/// Why a text is no version of a spec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParseError {
  EmptyComponent,
  MissingComponent,
  ExtraComponent,
  LeadingZero,
  /// A component does not fit `u32`.
  Overflow,
  /// A byte that is neither a digit nor a dot.
  UnexpectedByte,
}
