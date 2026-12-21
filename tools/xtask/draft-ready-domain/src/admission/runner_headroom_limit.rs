// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunnerHeadroomLimit {
  Disabled,
  MinFree(u32),
  Unavailable,
  Invalid,
}
