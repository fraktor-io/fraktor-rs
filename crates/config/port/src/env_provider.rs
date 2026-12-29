// SPDX-License-Identifier: Apache-2.0

//! Access to environment variables.

use alloc::{string::String, vec::Vec};

use crate::EnvError;

/// The environment variables that substitutions fall back to and that `CONFIG_FORCE_` overrides come from.
///
/// Names are case-sensitive on every platform.
pub trait EnvProvider {
  /// Returns the value of the variable `name`, or `None` when it is not set. An empty string is a value.
  ///
  /// # Errors
  ///
  /// Returns an [`EnvError`] when the value cannot be read or is no Unicode text.
  fn get(&self, name: &str) -> Result<Option<String>, EnvError>;

  /// Returns the names of all variables that start with `prefix`, in any order.
  ///
  /// # Errors
  ///
  /// Returns an [`EnvError`] when the names cannot be read or one of them is no Unicode text.
  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError>;
}
