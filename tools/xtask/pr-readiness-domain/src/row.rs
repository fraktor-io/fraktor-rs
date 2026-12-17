// SPDX-License-Identifier: Apache-2.0
use crate::Status;
use alloc::string::String;
pub struct Row {
  pub number: u64,
  pub base: String,
  pub status: Status,
  pub previous: Option<(String, String)>,
}

impl Row {
  pub fn was_blocked(&self) -> bool {
    self.previous.as_ref().is_some_and(|prior| prior.0 == "failure")
  }
}
