// SPDX-License-Identifier: Apache-2.0

//! Error variants returned by [`crate::resolve::VisitStack`].

/// Failure reported when pushing a node onto a [`crate::resolve::VisitStack`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VisitError {
  /// The node is already active on the stack, forming a cycle.
  Cycle,
  /// Pushing another node would exceed the configured stack capacity.
  DepthExceeded,
}
