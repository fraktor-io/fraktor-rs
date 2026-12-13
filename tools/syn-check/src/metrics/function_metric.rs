// SPDX-License-Identifier: Apache-2.0

//! Complexity measurements for a single function or method.

use std::path::PathBuf;

use super::scope::Scope;

/// Complexity measurements for a single function or method.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionMetric {
  pub file: PathBuf,
  pub line: usize,
  pub function: String,
  pub crate_name: String,
  pub scope: Scope,
  pub cyclomatic: usize,
  pub cognitive: usize,
  pub lines: usize,
}
