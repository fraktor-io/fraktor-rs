// SPDX-License-Identifier: Apache-2.0

//! Restriction that a self-referential definition puts on lookups of its own field (#1015).

/// Number of earlier definitions that stay visible, and the paths that the restriction covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupRestriction {
  visible_layers: usize,
  whole_field_only: bool,
}

impl LookupRestriction {
  /// Restricts the field and every path inside it, for a definition that is a substitution.
  pub fn subtree(visible_layers: usize) -> Self {
    Self { visible_layers, whole_field_only: false }
  }

  /// Restricts the field but no path inside it, for an object inside a concatenation.
  ///
  /// The fields of that object are definitions of their own, so `${bar.foo}` looks forward there.
  pub fn whole_field(visible_layers: usize) -> Self {
    Self { visible_layers, whole_field_only: true }
  }

  /// Returns `true` when this restriction answers a lookup that has `inner_segments` path segments
  /// after the restricted field.
  pub fn covers(self, inner_segments: usize) -> bool {
    !self.whole_field_only || inner_segments == 0
  }

  /// Returns `true` when this restriction shows strictly less than `current` and must replace it.
  ///
  /// Scopes change only through this relation, so every chain of nested scopes is finite.
  pub fn narrows(self, current: Self) -> bool {
    if self.visible_layers == current.visible_layers {
      !self.whole_field_only && current.whole_field_only
    } else {
      self.visible_layers < current.visible_layers
    }
  }
}
