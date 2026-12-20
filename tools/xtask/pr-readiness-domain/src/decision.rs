// SPDX-License-Identifier: Apache-2.0
use crate::Verdict;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Input {
  Transient,
  Fatal,
  Recalculating,
  Clear,
}

/// GitHub `pullRequest.mergeable` value parsed at the API boundary (#2085).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mergeability {
  Mergeable,
  Conflicting,
  Unknown,
  Invalid,
}

/// Whether review readiness is evaluated for a PR head commit or a synthesized GitHub Merge Queue
/// (`merge_group`) commit whose conflict-free tree already exists (#2085).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReviewTarget {
  PullRequest,
  MergeGroup,
}

pub fn decide(evidence: Input, blocked: bool, exhausted: bool) -> Verdict {
  match evidence {
    | Input::Fatal => Verdict::Error,
    | _ if blocked => Verdict::Failure,
    | Input::Clear if !exhausted => Verdict::Success,
    | _ => Verdict::Pending,
  }
}

/// Maps `pullRequest.mergeable` to a review `Input` for the target commit kind (#2085).
///
/// On a PR head (`PullRequest`), `Unknown` stays `Input::Recalculating` (pending). On a
/// `merge_group` head (`MergeGroup`), GitHub Merge Queue has already synthesized the conflict-free
/// merge commit (`mergeQueue.entries[].headCommit.oid` or `merge_group.head_sha`) and does not
/// recompute `pullRequest.mergeable` while the PR remains queued after an earlier batch merges;
/// `Unknown` therefore maps to `Input::Clear` while `Conflicting` still blocks and `Invalid` stays
/// `Input::Fatal`.
pub fn mergeability_input(target: ReviewTarget, mergeability: Mergeability) -> Input {
  match (target, mergeability) {
    | (_, Mergeability::Invalid) => Input::Fatal,
    | (ReviewTarget::PullRequest, Mergeability::Unknown) => Input::Recalculating,
    | (ReviewTarget::MergeGroup, Mergeability::Unknown)
    | (_, Mergeability::Mergeable | Mergeability::Conflicting) => Input::Clear,
  }
}

/// Evaluates the review readiness verdict for one PR head or `merge_group` head (#2085).
pub fn review_verdict(
  target: ReviewTarget,
  mergeability: Mergeability,
  open_threads: bool,
  exhausted: bool,
) -> Verdict {
  let blocked = open_threads || matches!(mergeability, Mergeability::Conflicting);
  decide(mergeability_input(target, mergeability), blocked, exhausted)
}

/// A pending result does not replace a published failure (`blocked`) unless every row's review
/// read was complete and found no blocker (`cleared`). Then the pending comes from the CI gate, and
/// keeping the failure would hold a recovered Draft head at failure for good (#1269).
pub fn retains(blocked: bool, cleared: bool) -> bool {
  blocked && !cleared
}

pub fn classify(denied: bool, retryable: bool, incomplete: bool) -> Input {
  if denied && !retryable && !incomplete {
    Input::Fatal
  } else {
    Input::Transient
  }
}

pub fn request_failure(diagnostic: &str, incomplete: bool) -> Input {
  let message = diagnostic.to_ascii_lowercase();
  let retryable = [
    "rate limit",
    "rate_limit",
    "rate-limit",
    "too many requests",
    "ratelimit",
    "secondary",
    "abuse",
    "retry-after",
    "http 429",
    "http 5",
    "timeout",
    "timed out",
  ]
  .iter()
  .any(|hint| message.contains(hint));
  let denied = ["http 403", "http 401", "bad credentials", "resource not accessible by integration"]
    .iter()
    .any(|hint| message.contains(hint));
  classify(denied, retryable, incomplete)
}

/// Only a 2xx response can acknowledge a status write.
pub fn refused_status(status: u16) -> bool {
  !matches!(status, 200..=299)
}

/// Only a secondary rate limit makes a 403 retryable.
pub fn retryable_status(status: u16, secondary: bool) -> bool {
  status == 429 || status == 502 || status == 503 || status == 504 || (status == 403 && secondary)
}
