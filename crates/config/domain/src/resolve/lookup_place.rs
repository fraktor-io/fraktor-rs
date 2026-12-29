// SPDX-License-Identifier: Apache-2.0

use crate::resolve::LookupStep;

/// A place at which the path of a substitution is looked up. In an included document it is first taken to begin at the
/// object that has the `include` statement, and then at the configuration root (`HOCON.md:1008-1049`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupPlace {
  /// The object that has the `include` statement.
  IncludeSite,
  /// The configuration root.
  Root,
}

impl LookupPlace {
  /// The first place for a path of which the first `include_keys` keys name the include site. The site of a document
  /// that is included at the root, and of one that is not included, is the root itself.
  #[must_use]
  pub const fn first(include_keys: usize) -> Self {
    if include_keys > 0 {
      Self::IncludeSite
    } else {
      Self::Root
    }
  }

  /// The number of keys that the path loses at its start when it is looked up here.
  #[must_use]
  pub const fn skipped_keys(self, include_keys: usize) -> usize {
    match self {
      | Self::IncludeSite => 0,
      | Self::Root => include_keys,
    }
  }

  /// Decides how the lookup goes on. `is_found` tells whether a value stands at the path here, and `closes_cycle`
  /// whether the reference leads back to a value that is being evaluated. Such a reference has found its field, though
  /// nothing is left there for it to read, so it does not go on to another one.
  #[must_use]
  pub const fn after(self, is_found: bool, closes_cycle: bool) -> LookupStep {
    match (self, is_found, closes_cycle) {
      | (_, true, _) => LookupStep::Value,
      | (Self::IncludeSite, false, true) => LookupStep::Missing,
      | (Self::IncludeSite, false, false) => LookupStep::Root,
      | (Self::Root, false, _) => LookupStep::Environment,
    }
  }
}
