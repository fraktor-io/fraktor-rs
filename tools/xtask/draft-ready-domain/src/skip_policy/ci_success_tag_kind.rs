// SPDX-License-Identifier: Apache-2.0

/// Classification of a CI Success tag check name for Draft Ready skip policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CiSuccessTagKind {
  /// Unexpanded Draft-time tag name (`CI Success tag #${{ github.event.pull_request.number }}`).
  Unexpanded,
  /// Expanded canonical per-PR tag name (`CI Success tag #<N>`).
  Expanded,
}
