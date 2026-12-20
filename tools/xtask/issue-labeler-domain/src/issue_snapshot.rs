// SPDX-License-Identifier: Apache-2.0
use alloc::string::String;
use alloc::vec::Vec;

use crate::issue_input::IssueInput;

/// Point-in-time state of a GitHub issue returned by the REST API.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IssueSnapshot {
  /// Issue number.
  pub number: u64,
  /// `true` when `state == "open"`.
  pub is_open: bool,
  /// `true` when the item carries a `pull_request` object and must be excluded.
  pub is_pull_request: bool,
  /// Title, body, and optional GitHub issue type.
  pub input: IssueInput,
  /// Label names currently attached to the issue.
  pub existing_labels: Vec<String>,
}
