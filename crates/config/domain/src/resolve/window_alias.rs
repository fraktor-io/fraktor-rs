// SPDX-License-Identifier: Apache-2.0

//! Definitions whose field has the value of the substitution target (#1015).

use crate::resolve::ReadScope;

/// Decides whether the field of a window has the value of the substitution that defines it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowAlias {
  /// The field and the target of its definition have one value.
  Alias,
  /// The field has the value of the target merged over its own earlier definitions. A value that was
  /// read in this window has those already. A value from an outer window can lack them.
  Merged,
  /// The field can have another value than the target of its definition.
  Separate,
}

impl WindowAlias {
  /// Decides per `HOCON.md` lines 784-806 and 883-890, by which a mere substitution gives its field
  /// the value of the target, unless a later definition of the field has a value. An object is merged
  /// with the earlier definitions of the field.
  ///
  /// `is_substitution` tells whether the definition is a mere substitution, and `is_hidden` whether a
  /// later definition in the same merge stack has a value. `has_fallback` tells whether the next earlier
  /// definition can add fields to an object, which an array or a simple value cannot. `outer` is the
  /// innermost open window of the same field or of an object around it, if there is one. The definition
  /// in that window is a later one, so this definition decides the field only when mere substitutions
  /// alone lead from there to `scope`, where this definition is entered.
  pub fn decide(
    is_substitution: bool,
    is_hidden: bool,
    has_fallback: bool,
    outer: Option<usize>,
    scope: ReadScope,
  ) -> Self {
    let has_outer_value = match outer {
      | Some(outer) => scope.in_target().settles(outer),
      | None => true,
    };
    if is_substitution && !is_hidden && has_outer_value {
      if has_fallback {
        Self::Merged
      } else {
        Self::Alias
      }
    } else {
      Self::Separate
    }
  }

  /// Returns `true` when the field has the value of the target, merged with earlier definitions or not.
  pub fn is_alias(self) -> bool {
    match self {
      | Self::Alias | Self::Merged => true,
      | Self::Separate => false,
    }
  }
}
