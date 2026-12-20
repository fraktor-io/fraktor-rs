// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  Pending,
  Failure,
  Error,
  Success,
}

impl Verdict {
  pub fn state(self) -> &'static str {
    match self {
      | Self::Pending => "pending",
      | Self::Failure => "failure",
      | Self::Error => "error",
      | Self::Success => "success",
    }
  }
}
