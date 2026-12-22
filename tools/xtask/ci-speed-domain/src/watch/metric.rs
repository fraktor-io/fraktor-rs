// SPDX-License-Identifier: Apache-2.0
/// A watched duration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metric {
  /// Runs of the merge group.
  MergeQueue,
  /// The last CI run of a merged pull request.
  PullRequest,
}
