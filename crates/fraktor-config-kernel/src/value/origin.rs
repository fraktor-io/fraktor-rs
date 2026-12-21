// SPDX-License-Identifier: Apache-2.0

//! Source origin metadata attached to configuration values and parse errors.

use alloc::sync::Arc;
use core::fmt::{Display, Formatter, Result as FmtResult};

/// Source location metadata (HOCON analogue: `ConfigOrigin`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Origin {
  description: Arc<str>,
  line: usize,
}

impl Origin {
  /// Creates an origin with description and 1-based line number (`0` when unspecified).
  pub fn new(description: &str, line: usize) -> Self {
    Self { description: Arc::from(description), line }
  }

  /// Returns the source description.
  pub fn description(&self) -> &str {
    &self.description
  }

  /// Returns the 1-based line number (`0` when unspecified).
  pub fn line(&self) -> usize {
    self.line
  }

  /// Returns a clone of this origin with an updated line number.
  pub fn with_line(&self, line: usize) -> Self {
    Self { description: Arc::clone(&self.description), line }
  }
}

impl Display for Origin {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    if self.line > 0 {
      write!(f, "{}: {}", self.description, self.line)
    } else {
      f.write_str(&self.description)
    }
  }
}
