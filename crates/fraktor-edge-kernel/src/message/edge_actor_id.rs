// SPDX-License-Identifier: Apache-2.0

//! Identifier of an actor addressed through an edge session.

/// Number that both ends of a session have agreed to use for one actor.
///
/// A constrained device cannot afford an actor path in every frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EdgeActorId(u32);

impl EdgeActorId {
  /// Wraps the number assigned to an actor.
  #[must_use]
  pub const fn new(value: u32) -> Self {
    Self(value)
  }

  /// Returns the number assigned to the actor.
  #[must_use]
  pub const fn value(self) -> u32 {
    self.0
  }
}
