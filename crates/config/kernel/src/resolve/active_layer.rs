// SPDX-License-Identifier: Apache-2.0

use alloc::{string::String, vec::Vec};

use fraktor_config_domain::resolve::{StackScope, StackWindow};

use crate::value::{ConfigValue, Unresolved};

/// A merge layer that is being evaluated.
pub(super) struct ActiveLayer {
  pub(super) field: Vec<String>,
  /// The layers of `field` below this one.
  pub(super) below: Vec<ConfigValue>,
  /// Whether a reference to `field` reads `below`. A reference inside a list or an object looks at the final value
  /// (`HOCON.md:684-689`).
  pub(super) looks_back: bool,
  /// Whether this layer is a merge stack of its own, which stands apart from `below` (`ConfigValue::set_apart`).
  pub(super) is_apart: bool,
  /// Whether this layer is a concatenation and the only definition of `field`.
  pub(super) is_only_append: bool,
  /// The layers around this one that can still add something to `below`.
  pub(super) scope: StackScope,
}

impl ActiveLayer {
  /// The layer at `index` of the merge stack of `field`.
  pub(super) fn of_stack(field: &[String], layers: &[ConfigValue], index: usize, scope: StackScope) -> Self {
    let window = StackWindow::below(index, layers.len());
    let below = layers[window.start()..window.end()].to_vec();
    let is_apart = !below.is_empty() && matches!(layers[index], ConfigValue::Unresolved(Unresolved::DelayedMerge(..)));
    let is_only_append = matches!(layers, [ConfigValue::Unresolved(Unresolved::Concatenation(..))]);
    let looks_back = matches!(layers[index], ConfigValue::Unresolved(_));
    Self { field: field.to_vec(), below, looks_back, is_apart, is_only_append, scope }
  }

  /// The layer of the entry `field` in an object that is the value of other fields as well.
  pub(super) const fn of_entry(field: Vec<String>, below: Vec<ConfigValue>, scope: StackScope) -> Self {
    Self { field, below, looks_back: true, is_apart: false, is_only_append: false, scope }
  }
}
