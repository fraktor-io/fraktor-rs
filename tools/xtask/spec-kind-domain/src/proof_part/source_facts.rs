// SPDX-License-Identifier: Apache-2.0
use super::ParentEntry;
use crate::Declared;

/// The parent, and what the texts of the part and of the parent say.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceFacts {
  pub parent_entry:          ParentEntry,
  pub part_header:           Declared,
  pub parent_header:         Declared,
  /// The part declares a `var` or a `run`.
  pub declares_own:          bool,
  /// The part imports the file of the parent itself, not through another file.
  pub imports_parent:        bool,
  /// The part imports a file with a `var` that the parent does not import.
  pub imports_foreign_state: bool,
}
