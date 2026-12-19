// SPDX-License-Identifier: Apache-2.0
/// Where a closure literal appears in a block.
#[derive(Clone, Copy)]
pub enum ClosureSite {
  /// Passed to a call or used inside another expression.
  Operand,
  /// The whole initializer of `let <name> = ..`.
  Bound,
  /// A whole statement, dropped without a call.
  Statement,
}
