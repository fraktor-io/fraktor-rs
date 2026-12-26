// SPDX-License-Identifier: Apache-2.0

//! Result that the memo tables retain.

use crate::resolve::{node::Node, resolved_slot::ResolvedSlot};

/// Result of an evaluation, either to the outermost value or to the end.
#[derive(Debug, Clone)]
pub(crate) enum Retained<'a> {
  Node(Node<'a>),
  Slot(ResolvedSlot),
}

impl Retained<'_> {
  pub(crate) fn has_value(&self) -> bool {
    !matches!(self, Self::Node(Node::Omitted) | Self::Slot(ResolvedSlot::Omitted))
  }
}
