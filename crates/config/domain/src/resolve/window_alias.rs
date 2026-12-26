// SPDX-License-Identifier: Apache-2.0

//! Definitions whose field has the value of the substitution target (#1015).

/// Decides whether the field of a window has the value of the substitution that defines it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowAlias {
  /// The field and the target of its definition have one value.
  Alias,
  /// The field can have another value than the target of its definition.
  Separate,
}

impl WindowAlias {
  /// Decides per `HOCON.md` lines 784-806 and 883-890, by which a mere substitution gives its field
  /// the value of the target, unless a later definition of the field has a value.
  ///
  /// `is_substitution` tells whether the definition is a mere substitution, and `is_hidden` whether a
  /// later definition in the same merge stack has a value. `outer` is the verdict on the innermost
  /// open window of the same field, whose definition led to this one, if there is such a window.
  pub fn decide(is_substitution: bool, is_hidden: bool, outer: Option<Self>) -> Self {
    let leads_here = match outer {
      | Some(outer) => outer.is_alias(),
      | None => true,
    };
    if is_substitution && !is_hidden && leads_here {
      Self::Alias
    } else {
      Self::Separate
    }
  }

  /// Returns `true` when the field has the value of the target.
  pub fn is_alias(self) -> bool {
    match self {
      | Self::Alias => true,
      | Self::Separate => false,
    }
  }
}
