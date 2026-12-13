// SPDX-License-Identifier: Apache-2.0

//! Line-count summary for a single source file.

use std::path::PathBuf;

use super::scope::Scope;

/// Line-count summary for a single source file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMetric {
  pub file: PathBuf,
  pub crate_name: String,
  pub scope: Scope,
  pub lines: usize,
  pub sloc: usize,
}
