// SPDX-License-Identifier: Apache-2.0

//! Relevance of an open self-reference window for a path that a substitution target reads (#1015).

/// Decides whether an open window can change what a substitution target reads at one path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowRelevance {
  /// The window may show an earlier definition, so the path can have another value in it.
  Relevant,
  /// The path has its final value inside the window as well.
  Irrelevant,
}

impl WindowRelevance {
  /// Decides per `HOCON.md` lines 843-853, by which only a self-reference looks back at an earlier
  /// value, and every other substitution has the final value of its path.
  ///
  /// Reading a path reads every field at or below it. `window_at_or_below` tells whether the window
  /// belongs to one of those. `window_at_or_above` tells whether it belongs to the path or to an
  /// object around it. The latter looks backward only for a `is_direct` part of its definition, and
  /// not from inside an array or an object there.
  pub fn decide(window_at_or_below: bool, window_at_or_above: bool, is_direct: bool) -> Self {
    if window_at_or_below || (window_at_or_above && is_direct) {
      Self::Relevant
    } else {
      Self::Irrelevant
    }
  }
}
