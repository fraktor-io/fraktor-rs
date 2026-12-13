// SPDX-License-Identifier: Apache-2.0

//! Analysis result for a single source file.

use super::{file_metric::FileMetric, function_metric::FunctionMetric};

/// Analysis result for a single source file.
#[derive(Debug, Clone)]
pub struct FileAnalysis {
  pub file_metric: FileMetric,
  pub functions: Vec<FunctionMetric>,
}
