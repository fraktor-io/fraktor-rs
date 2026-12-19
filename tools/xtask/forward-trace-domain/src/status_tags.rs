// SPDX-License-Identifier: Apache-2.0
use crate::StatusWord;

/// The `@status:` tags of one scenario.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatusTags {
  Missing,
  One(StatusWord),
  Several,
}
