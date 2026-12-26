// SPDX-License-Identifier: Apache-2.0

//! Result of evaluating a definition as far as its outermost value.

use alloc::boxed::Box;

use crate::{resolve::lazy_object::LazyObject, value::ConfigValue};

/// Outermost value of a definition.
#[derive(Debug, Clone)]
pub(crate) enum Node<'a> {
  /// The definition has no value.
  Omitted,
  /// A list or a simple value.
  Value(ConfigValue),
  /// An object with fields that are still to be evaluated.
  Object(Box<LazyObject<'a>>),
  /// A value that keeps a missing substitution, when the options allow it.
  Kept(ConfigValue),
}
