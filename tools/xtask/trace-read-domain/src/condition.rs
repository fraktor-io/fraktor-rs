// SPDX-License-Identifier: Apache-2.0
/// What the source alone says about a `cfg` predicate or a branch condition.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Condition {
  Always,
  Never,
  Unknown,
}
