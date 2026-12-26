// SPDX-License-Identifier: Apache-2.0

//! Self-reference windows that the evaluation of a substitution target looked into (#1015).

use crate::resolve::WindowAlias;

/// The outermost windows that a target looked backward in, by index in the order of opening.
///
/// A look that finds a value and one that finds none are kept apart. The value belongs to the window.
/// A reference without one is missing, as at the end of any cycle that nothing resolves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowReads {
  value: Option<usize>,
  missing: Option<usize>,
}

impl WindowReads {
  /// Creates the reads of a target that looked into no window.
  pub fn unread() -> Self {
    Self { value: None, missing: None }
  }

  /// Adds a look into the window at `index`. `found` tells whether it gave a value.
  pub fn with_read(self, index: usize, found: bool) -> Self {
    if found {
      Self { value: Self::lowest(self.value, Some(index)), missing: self.missing }
    } else {
      Self { value: self.value, missing: Self::lowest(self.missing, Some(index)) }
    }
  }

  /// Adds a look that found a value in the window at `index`, unless that value settles the reference.
  ///
  /// `HOCON.md` lines 883-890: a substitution is resolved once, with the result retained. The result
  /// stays visible, and so settles the reference, in two cases. The reference is inside an array or an
  /// object that was entered after the window opened, which is so for the first `container_floor`
  /// windows. Or the `definition` of the window is an alias: a mere substitution that nothing hides,
  /// so that its field has the value of the target.
  pub fn with_value_read(self, index: usize, container_floor: usize, definition: WindowAlias) -> Self {
    if definition.is_alias() || index < container_floor {
      self
    } else {
      self.with_read(index, true)
    }
  }

  /// Adds the reads of a target that was evaluated as a part of this one.
  pub fn merged(self, inner: Self) -> Self {
    Self { value: Self::lowest(self.value, inner.value), missing: Self::lowest(self.missing, inner.missing) }
  }

  /// Returns `true` when a value came from one of the first `open_windows` windows.
  pub fn found_value_in(self, open_windows: usize) -> bool {
    Self::is_within(self.value, open_windows)
  }

  /// Returns `true` when one of the first `open_windows` windows had no value to give.
  pub fn found_nothing_in(self, open_windows: usize) -> bool {
    Self::is_within(self.missing, open_windows)
  }

  fn lowest(left: Option<usize>, right: Option<usize>) -> Option<usize> {
    match (left, right) {
      | (Some(a), Some(b)) => Some(if a <= b { a } else { b }),
      | (Some(a), None) => Some(a),
      | (None, other) => other,
    }
  }

  fn is_within(index: Option<usize>, open_windows: usize) -> bool {
    match index {
      | Some(index) => index < open_windows,
      | None => false,
    }
  }
}
