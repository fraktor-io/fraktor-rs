// SPDX-License-Identifier: Apache-2.0
use crate::Status;
use alloc::string::String;
pub struct Row {
  pub number: u64,
  pub base: String,
  pub status: Status,
  pub previous: Option<(String, String)>,
  /// The review read was complete and found no blocker, so only the CI gate can hold the head.
  pub cleared: bool,
}

impl Row {
  pub fn was_blocked(&self) -> bool {
    self.previous.as_ref().is_some_and(|prior| prior.0 == "failure")
  }
}
