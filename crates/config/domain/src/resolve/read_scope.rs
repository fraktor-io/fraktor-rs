// SPDX-License-Identifier: Apache-2.0

//! Windows whose values settle a reference of the substitution target being evaluated (#1015).

use crate::resolve::WindowAlias;

/// Where the evaluation stands between the open windows and the target being evaluated.
///
/// `HOCON.md` lines 883-890: a substitution is resolved once, with the result retained. A value that
/// the target reads in a window settles the reference in two cases, and the result stays visible.
/// Either the reference is inside an array or an object of the target itself, or the field of the
/// window has the value of the target, because mere substitutions alone lead from the window to it.
/// A field on the way that merges the value with its own earlier definitions ends that for the windows
/// outside it. Otherwise the value is an intermediate one, and the target has another value outside
/// the window.
///
/// A value that was found by breaking a cycle lacks the references that were left out. A target that
/// is a mere substitution has the final value of the field, to which a lower definition can still add
/// those (`HOCON.md` lines 847-853), so such a value settles nothing for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadScope {
  /// The first window whose value settles a reference at hand.
  settled_from: Option<usize>,
  /// The first window from which mere substitutions alone lead here, without a merge on the way.
  alias_from: Option<usize>,
  /// Whether mere substitutions alone lead from the target to here.
  is_reference: bool,
}

impl ReadScope {
  /// Creates the scope outside all windows and targets.
  pub fn outside() -> Self {
    Self { settled_from: None, alias_from: None, is_reference: false }
  }

  /// Enters an array or an object of the target.
  pub fn in_container(self) -> Self {
    Self { settled_from: Some(0), alias_from: None, is_reference: false }
  }

  /// Enters a part of a concatenation of the target.
  pub fn in_concatenation(self) -> Self {
    Self { settled_from: self.settled_from, alias_from: None, is_reference: false }
  }

  /// Enters the window at `index`, the innermost one. `definition` is the verdict on its definition.
  pub fn in_window(self, index: usize, definition: WindowAlias) -> Self {
    let alias_from = match (definition, self.alias_from) {
      | (WindowAlias::Separate, _) => None,
      | (WindowAlias::Merged, _) | (WindowAlias::Alias, None) => Some(index),
      | (WindowAlias::Alias, outer) => outer,
    };
    Self { settled_from: self.settled_from, alias_from, is_reference: self.is_reference && definition.is_alias() }
  }

  /// Enters the target of the substitution at hand.
  pub fn in_target(self) -> Self {
    Self { settled_from: self.alias_from, alias_from: self.alias_from, is_reference: true }
  }

  /// Looks at a value for the reference at hand. `cycle_broken` tells whether a reference was left out
  /// of the value to break a cycle.
  pub fn at_value(self, cycle_broken: bool) -> Self {
    if cycle_broken && self.is_reference {
      Self { settled_from: None, alias_from: self.alias_from, is_reference: true }
    } else {
      self
    }
  }

  /// Returns `true` when a value from the window at `index` settles the reference at hand.
  pub fn settles(self, index: usize) -> bool {
    match self.settled_from {
      | Some(from) => from <= index,
      | None => false,
    }
  }
}
