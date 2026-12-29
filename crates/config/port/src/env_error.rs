// SPDX-License-Identifier: Apache-2.0

//! Failures to read the environment.

use alloc::string::String;
use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

/// Reason why an [`EnvProvider`](crate::EnvProvider) cannot tell what the environment holds.
///
/// A variable that is not set is no failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvError {
  /// The name or the value of a variable is no Unicode text.
  NotUnicode {
    /// The name of the variable, with a replacement character for each part that is no Unicode text.
    name: String,
  },
  /// The environment cannot be read.
  Unavailable {
    /// Why the read failed.
    reason: String,
  },
}

impl Display for EnvError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::NotUnicode { name } => write!(f, "environment variable '{name}' is not valid Unicode"),
      | Self::Unavailable { reason } => write!(f, "environment cannot be read: {reason}"),
    }
  }
}

impl Error for EnvError {}
