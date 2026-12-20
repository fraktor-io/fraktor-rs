// SPDX-License-Identifier: Apache-2.0
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LaneAssignment {
  Tests,
  Lints,
  Tools,
}
