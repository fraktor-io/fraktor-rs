// SPDX-License-Identifier: Apache-2.0
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
  PullRequest,
  MergeGroup,
  Push,
  Dispatch,
}
