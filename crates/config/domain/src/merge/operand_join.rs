// SPDX-License-Identifier: Apache-2.0

/// When the operands of a concatenation become one value while references in them still wait (#3631).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperandJoin {
  /// The operands are joined now.
  Now,
  /// The concatenation is kept for a later pass, and its text has the operands side by side.
  Later,
}

impl OperandJoin {
  /// Decides for operands of which some are not resolved.
  ///
  /// Objects can be joined now, entry by entry. The text of an operand cannot say that its object, or one inside it,
  /// has replaced a value (`has_replaced`), so a joined object is needed there. Below that value nothing is merged
  /// (`HOCON.md:207-212,228-238`). An operand that leads back to the field (`leads_back`) has to stay a reference.
  #[must_use]
  pub const fn decide(are_objects: bool, has_replaced: bool, leads_back: bool) -> Self {
    if are_objects && has_replaced && !leads_back {
      Self::Now
    } else {
      Self::Later
    }
  }
}
