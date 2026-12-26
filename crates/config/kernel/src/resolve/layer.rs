// SPDX-License-Identifier: Apache-2.0

//! One definition in the merge stack of a field.

use alloc::rc::Rc;
use core::ptr;

use crate::{resolve::layer_stack::LayerStack, value::ConfigValue};

/// Definition that is evaluated only when something reads it.
#[derive(Debug, Clone)]
pub(crate) enum Layer<'a> {
  /// Definition as written in the document, with the scope that its substitutions are looked up in.
  Written { value: &'a ConfigValue, scope: u32 },
  /// Field of an object that a substitution copied here. It keeps its own merge stack.
  Copied(Rc<LayerStack<'a>>),
  /// Field of an object that is already resolved.
  Resolved { id: usize, value: Rc<ConfigValue> },
}

impl Layer<'_> {
  /// Returns `true` when both layers are the same definition, in any scope.
  pub(crate) fn same_definition(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Written { value: left, .. }, Self::Written { value: right, .. }) => ptr::eq(*left, *right),
      | (Self::Copied(left), Self::Copied(right)) => {
        left.layers.len() == right.layers.len() && right.ends_with_definitions_of(left)
      },
      | (Self::Resolved { value: left, .. }, Self::Resolved { value: right, .. }) => {
        Rc::ptr_eq(left, right) || left == right
      },
      | _ => false,
    }
  }

  /// Returns `true` when no layer below this one can contribute to the field.
  pub(crate) fn hides_layers_below(&self) -> bool {
    let value = match self {
      | Self::Written { value, .. } => value,
      | Self::Resolved { value, .. } => value.as_ref(),
      | Self::Copied(_) => return false,
    };
    match value {
      | ConfigValue::Object(object) => object.ignores_fallbacks(),
      | ConfigValue::Unresolved(_) => false,
      | _ => true,
    }
  }
}
