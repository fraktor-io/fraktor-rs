// SPDX-License-Identifier: Apache-2.0
use alloc::string::String;
use alloc::vec::Vec;

use crate::glob::matches_glob;

/// One label entry parsed from `.github/labeler.yml`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LabelRule {
  /// Target label name (e.g. `area:actor-classic`, `ci`, `documentation`).
  pub label: String,
  /// Glob patterns from `changed-files[*].any-glob-to-any-file[*]`.
  pub globs: Vec<String>,
}

impl LabelRule {
  /// Returns `true` if any glob in this rule matches `path`.
  #[must_use]
  pub fn matches_path(&self, path: &str) -> bool {
    self.globs.iter().any(|pattern| matches_glob(pattern, path))
  }
}
