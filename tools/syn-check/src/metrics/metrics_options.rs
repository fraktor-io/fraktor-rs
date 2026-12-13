// SPDX-License-Identifier: Apache-2.0

//! Options controlling `syn-check metrics`.

/// Options controlling `syn-check metrics`.
#[derive(Debug, Clone)]
pub struct MetricsOptions {
  pub repo: String,
  pub top: usize,
}

impl Default for MetricsOptions {
  fn default() -> Self {
    Self { repo: "fraktor-rs".to_string(), top: 20 }
  }
}
