// SPDX-License-Identifier: Apache-2.0

//! Merge stack of one field, with the latest definition first.

use alloc::vec::Vec;

use crate::{resolve::layer::Layer, value::ConfigPath};

/// Interned merge stack. Two stacks with the same `id` have the same definitions and scopes.
#[derive(Debug, Clone)]
pub(crate) struct LayerStack<'a> {
  pub(crate) id: u32,
  pub(crate) path: ConfigPath,
  /// `false` inside a list, where no path expression can name the field.
  pub(crate) addressable: bool,
  /// `true` when a definition in it is evaluated under a restriction.
  pub(crate) restricted: bool,
  pub(crate) layers: Vec<Layer<'a>>,
}

impl LayerStack<'_> {
  /// Returns `true` when the definitions of `lower` are the earliest definitions of this stack.
  pub(crate) fn ends_with_definitions_of(&self, lower: &Self) -> bool {
    let start = self.layers.len().checked_sub(lower.layers.len());
    start.is_some_and(|start| {
      self.layers[start..].iter().zip(&lower.layers).all(|(own, other)| own.same_definition(other))
    })
  }
}
