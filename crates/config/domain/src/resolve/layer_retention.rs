// SPDX-License-Identifier: Apache-2.0

//! Retention of the result of a merge-stack layer (#1015).

/// Decides whether the result of a merge-stack layer is kept until the innermost open window closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LayerRetention {
  /// The same occurrence has this result again.
  Retained,
  /// The result holds only for the evaluation at hand.
  Discarded,
}

impl LayerRetention {
  /// Decides per `HOCON.md` lines 794-800, by which each occurrence of a substitution is resolved once,
  /// with the result retained.
  ///
  /// A result that is not `is_whole` leaves hidden or unresolved parts out. With `cycle_broken`, it is
  /// what the occurrence has only as seen from inside that cycle.
  pub fn decide(is_whole: bool, cycle_broken: bool) -> Self {
    if is_whole && !cycle_broken {
      Self::Retained
    } else {
      Self::Discarded
    }
  }

  /// Returns the number of the outermost windows that a retained result may depend on.
  ///
  /// `enclosing` counts the open windows inside the one that keeps the result. It equals
  /// `open_windows` for a result that was found while no window was open.
  pub fn windows_read(open_windows: usize, enclosing: usize) -> usize {
    open_windows.saturating_sub(enclosing)
  }
}
