// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackpressureLimit {
  Unlimited,
  Max(u32),
  Unavailable,
  Invalid,
}
