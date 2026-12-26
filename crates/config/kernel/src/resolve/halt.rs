// SPDX-License-Identifier: Apache-2.0

//! Reason why an evaluation stopped without a result.

use alloc::{boxed::Box, string::String, vec::Vec};

use crate::config_error::ConfigError;

/// Failure inside the resolver. A cycle can still be broken by an optional substitution on it.
#[derive(Debug)]
pub(crate) enum Halt {
  /// The evaluation at index `head` was entered again.
  Cycle { head: usize, chain: Vec<String> },
  /// The document cannot be resolved.
  Failed(Box<ConfigError>),
}

impl From<ConfigError> for Halt {
  fn from(error: ConfigError) -> Self {
    Self::Failed(Box::new(error))
  }
}

impl From<Halt> for ConfigError {
  fn from(halt: Halt) -> Self {
    match halt {
      | Halt::Cycle { chain, .. } => Self::Cycle { chain },
      | Halt::Failed(error) => *error,
    }
  }
}
