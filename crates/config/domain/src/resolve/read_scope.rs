// SPDX-License-Identifier: Apache-2.0

//! Windows whose values settle a reference of the substitution target being evaluated (#1015).

use crate::resolve::WindowAlias;

/// Where the evaluation stands between the open windows and the target being evaluated.
///
/// `HOCON.md` lines 883-890: a substitution is resolved once, with the result retained. A value that
/// the target reads in a window settles the reference in two cases, and the result stays visible.
/// Either the reference is inside an array or an object of the target itself, or the field of the
/// window has the value of the target, because mere substitutions alone lead from the window to it.
/// Otherwise the value is an intermediate one, and the target has another value outside the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadScope {
  /// The first window whose value settles a reference at hand.
  settled_from: Option<usize>,
  /// The first window from which mere substitutions alone lead here.
  alias_from: Option<usize>,
}

impl ReadScope {
  /// Creates the scope outside all windows and targets.
  pub fn outside() -> Self {
    Self { settled_from: None, alias_from: None }
  }

  /// Enters an array or an object of the target.
  pub fn in_container(self) -> Self {
    Self { settled_from: Some(0), alias_from: None }
  }

  /// Enters a part of a concatenation of the target.
  pub fn in_concatenation(self) -> Self {
    Self { settled_from: self.settled_from, alias_from: None }
  }

  /// Enters the window at `index`, the innermost one. `definition` is the verdict on its definition.
  pub fn in_window(self, index: usize, definition: WindowAlias) -> Self {
    let alias_from = match (definition, self.alias_from) {
      | (WindowAlias::Separate, _) => None,
      | (WindowAlias::Alias, None) => Some(index),
      | (WindowAlias::Alias, outer) => outer,
    };
    Self { settled_from: self.settled_from, alias_from }
  }

  /// Enters the target of the substitution at hand.
  pub fn in_target(self) -> Self {
    Self { settled_from: self.alias_from, alias_from: self.alias_from }
  }

  /// Returns `true` when a value from the window at `index` settles the reference at hand.
  pub fn settles(self, index: usize) -> bool {
    match self.settled_from {
      | Some(from) => from <= index,
      | None => false,
    }
  }
}
