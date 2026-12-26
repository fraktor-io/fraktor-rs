// SPDX-License-Identifier: Apache-2.0

//! Merged object whose fields are not evaluated yet.

use alloc::{collections::BTreeMap, rc::Rc, string::String};

use crate::{resolve::layer_stack::LayerStack, value::Origin};

/// Object that is resolved only as far as its keys.
#[derive(Debug, Clone)]
pub(crate) struct LazyObject<'a> {
  pub(crate) fields: BTreeMap<String, Rc<LayerStack<'a>>>,
  pub(crate) origin: Origin,
  /// `true` when the object hides every definition below it.
  pub(crate) closed: bool,
}
