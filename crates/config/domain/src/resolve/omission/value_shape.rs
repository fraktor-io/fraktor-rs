// SPDX-License-Identifier: Apache-2.0

/// One step in classifying a definition, starting at its leaves. Each child flag records whether
/// that child can be omitted. An object or list is a value even if all its entries disappear.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueShape {
  /// A scalar (including null), object or list.
  Concrete,
  /// A reference to a field that may be missing or involved in a cycle.
  Substitution {
    /// Whether the reference uses the optional syntax.
    optional: bool,
  },
  /// A concatenation or merge before its first value.
  Empty,
  /// The next operand of a concatenation.
  Part {
    /// Whether all preceding parts can disappear together.
    before: bool,
    /// Length of the unquoted whitespace before this operand.
    gap_bytes: usize,
    /// Whether this operand can disappear.
    value: bool,
  },
  /// The next layer of a merge, in descending priority.
  Layer {
    /// Whether the higher layers can all disappear.
    above: bool,
    /// Whether this layer can disappear.
    value: bool,
  },
  /// A definition evaluated in its original field.
  Copy {
    /// Whether the original definition can disappear.
    value: bool,
  },
}

impl ValueShape {
  /// A missing optional substitution leaves earlier definitions in place. Between two missing
  /// substitutions, whitespace still supplies a string (`HOCON.md:331-333,625-642,714-717`).
  #[must_use]
  pub const fn may_be_omitted(self) -> bool {
    match self {
      | Self::Concrete => false,
      | Self::Substitution { optional } => optional,
      | Self::Empty => true,
      | Self::Part { before, gap_bytes, value } => before && gap_bytes == 0 && value,
      | Self::Layer { above, value } => above && value,
      | Self::Copy { value } => value,
    }
  }
}
