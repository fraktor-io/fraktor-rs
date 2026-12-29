// SPDX-License-Identifier: Apache-2.0

//! The directory from which the name in an `include` statement leads (`HOCON.md:1148-1182`).

use crate::include::PathVerdict;

/// Where the way to the target of an `include` statement starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetBase {
  /// The name leads nowhere.
  Nowhere,
  /// The base root. An absolute name starts at the root of the file system instead and is left as it is as well.
  Root,
  /// The directory of the document that has the statement.
  Includer,
}

impl TargetBase {
  /// Decides the start of a name. `name` is what [`crate::include::IncludePathPolicy::InsideRoot`] says about the name
  /// alone, and `is_file` tells whether it stands in `file()`.
  #[must_use]
  pub const fn decide(name: PathVerdict, is_file: bool) -> Self {
    match (name, is_file) {
      | (PathVerdict::Invalid, _) => Self::Nowhere,
      | (PathVerdict::Absolute, _) | (_, true) => Self::Root,
      | (PathVerdict::Accepted | PathVerdict::AboveRoot, false) => Self::Includer,
    }
  }
}
