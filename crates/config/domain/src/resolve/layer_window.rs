// SPDX-License-Identifier: Apache-2.0

//! Visible definitions for a self-reference inside a merge-stack layer (#1015).

use crate::resolve::StackWindow;

/// Definitions that a self-reference may read while one layer of the merge stack at its path is
/// evaluated.
///
/// Only a substitution or a value concatenation makes a field self-referential. An array or an
/// object never looks backward (`HOCON.md` "Self-Referential Substitutions").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LayerWindow {
  /// The array or object opens no window. Its path is an active node of the visit stack, which
  /// reports the cycle.
  Unwindowed,
  /// The array or object shuts the window that is open at its path, so a self-reference is a cycle.
  Closed,
  /// The substitution or concatenation reads the layers in this window.
  Below(StackWindow),
}

impl LayerWindow {
  /// Selects the window of a layer. `is_container` tells an array or an object from a substitution
  /// or a concatenation, `path_windowed` whether a window is open at the path of the layer, and
  /// `below` is the part of the merge stack under the layer.
  pub fn select(is_container: bool, path_windowed: bool, below: StackWindow) -> Self {
    if !is_container {
      Self::Below(below)
    } else if path_windowed {
      Self::Closed
    } else {
      Self::Unwindowed
    }
  }

  /// Returns `true` when a self-reference finds a definition in this window. The layers below may
  /// then visit the active nodes again, so cycle detection starts anew.
  pub fn reads_layers(self) -> bool {
    match self {
      | Self::Below(window) => !window.is_empty(),
      | Self::Unwindowed | Self::Closed => false,
    }
  }
}
