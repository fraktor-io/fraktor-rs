// SPDX-License-Identifier: Apache-2.0
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Presence {
  Absent,
  Selected,
  Ignored,
  Filtered,
  Duplicate,
}
