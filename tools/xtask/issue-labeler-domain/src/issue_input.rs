// SPDX-License-Identifier: Apache-2.0
use alloc::string::String;

/// Untrusted text fields of a GitHub issue used for classification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IssueInput {
  /// Issue title.
  pub title: String,
  /// Issue body (empty string when null in the API response).
  pub body: String,
  /// Explicit GitHub issue type name (e.g. `Bug`, `Enhancement`), if set.
  pub issue_type: Option<String>,
}
