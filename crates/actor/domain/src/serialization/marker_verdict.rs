// SPDX-License-Identifier: Apache-2.0

//! Whether a concrete type can be registered as a subtype of a marker.

#[cfg(test)]
#[path = "marker_verdict_test.rs"]
mod tests;

/// The outcome of registering a concrete type under a name as a subtype of a marker.
///
/// Apache Pekko v2.0.0 tests the marker with a type pattern (`actor/dungeon/Dispatch.scala:190`).
/// Scala rules out what is a conflict here: one name for two classes, a marker that is a concrete
/// class, and a class that inherits from itself.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum MarkerVerdict {
  /// Nothing is in the way.
  Register,
  /// The name is the one of the marker.
  MarkerName,
  /// The name belongs to another type or to an abstract one.
  TakenName,
  /// The name of the marker belongs to a concrete type.
  ConcreteMarker,
  /// The marker inherits from the type already.
  Cycle,
}

impl MarkerVerdict {
  /// Decides before anything is registered. Of several conflicts it reports the first in the order
  /// of the variants.
  ///
  /// `is_marker_name` tells that the two names are equal. `same_type` is whether the name belongs to
  /// the type, and `marker_is_abstract` whether the marker has no concrete type; each is `None` where
  /// the name is free. `marker_inherits` tells that the marker is a subtype of the type.
  #[must_use]
  pub const fn decide(
    is_marker_name: bool,
    same_type: Option<bool>,
    marker_is_abstract: Option<bool>,
    marker_inherits: bool,
  ) -> Self {
    if is_marker_name {
      Self::MarkerName
    } else if matches!(same_type, Some(false)) {
      Self::TakenName
    } else if matches!(marker_is_abstract, Some(false)) {
      Self::ConcreteMarker
    } else if marker_inherits {
      Self::Cycle
    } else {
      Self::Register
    }
  }
}
