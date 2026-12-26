// SPDX-License-Identifier: Apache-2.0

//! Re-entry of a merge-stack definition that is still being evaluated (#1015).

/// A merge-stack definition that is being evaluated, in the order of opening.
///
/// `path` identifies the field, and `definition` one definition of a field together with the layers
/// that it may read. Both are equal exactly when the things they stand for are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenWindow {
  path: u32,
  definition: u32,
}

impl OpenWindow {
  /// Creates the window of `definition`, which belongs to the field `path`.
  pub fn new(path: u32, definition: u32) -> Self {
    Self { path, definition }
  }

  /// Returns the index of the innermost of `windows` that `opened` enters again.
  ///
  /// A self-reference to a field reads what the innermost window of that field shows. Entering a
  /// definition again is a cycle when every other field shows what it showed back then, because the
  /// evaluation then repeats itself. If another field has moved on to an earlier definition, the
  /// evaluation makes progress (`HOCON.md` "Self-Referential Substitutions").
  pub fn reentered(windows: &[Self], opened: Self) -> Option<usize> {
    let mut outer = windows.len();
    while outer > 0 {
      outer -= 1;
      let window = windows[outer];
      if window.path == opened.path
        && window.definition == opened.definition
        && Self::others_unchanged(windows, outer, opened.path)
      {
        return Some(outer);
      }
    }
    None
  }

  /// Returns `true` when every field but `path` shows the definition that it showed right after the
  /// window at `outer` was opened. Only fields with a later window can differ.
  fn others_unchanged(windows: &[Self], outer: usize, path: u32) -> bool {
    let mut index = windows.len();
    while index > outer + 1 {
      index -= 1;
      let later = windows[index].path;
      if later != path && !Self::shows_same(windows, outer + 1, later) {
        return false;
      }
    }
    true
  }

  /// Returns `true` when `path`, which has a window, shows the same definition in the first `count`
  /// windows as in all of them.
  fn shows_same(windows: &[Self], count: usize, path: u32) -> bool {
    match (Self::shown(windows, count, path), Self::shown(windows, windows.len(), path)) {
      | (Some(before), Some(now)) => before == now,
      | _ => false,
    }
  }

  /// Returns the definition in the innermost window of `path` among the first `count` windows.
  fn shown(windows: &[Self], count: usize, path: u32) -> Option<u32> {
    let mut index = count;
    while index > 0 {
      index -= 1;
      if windows[index].path == path {
        return Some(windows[index].definition);
      }
    }
    None
  }
}
