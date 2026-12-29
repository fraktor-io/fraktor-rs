// SPDX-License-Identifier: Apache-2.0

//! What an `include` statement asks for.

use alloc::string::String;

use crate::IncludeKind;

/// An `include` statement whose target the include path policy has accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncludeRequest {
  includer: String,
  target: String,
  kind: IncludeKind,
  required: bool,
}

impl IncludeRequest {
  /// Creates a request of the document `includer` for the path `target`.
  pub fn new(includer: impl Into<String>, target: impl Into<String>, kind: IncludeKind, required: bool) -> Self {
    Self { includer: includer.into(), target: target.into(), kind, required }
  }

  /// Returns the name of the document that has the statement.
  pub fn includer(&self) -> &str {
    &self.includer
  }

  /// Returns the path of the target below the base root.
  ///
  /// For [`IncludeKind::Heuristic`], the directory of the includer already stands before the name in the statement.
  pub fn target(&self) -> &str {
    &self.target
  }

  /// Returns how the statement names the target.
  pub fn kind(&self) -> IncludeKind {
    self.kind
  }

  /// Returns whether the statement has `required()` around the target, so that the load fails without it.
  pub fn is_required(&self) -> bool {
    self.required
  }
}
