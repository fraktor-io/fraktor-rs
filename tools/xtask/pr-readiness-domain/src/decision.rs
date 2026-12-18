// SPDX-License-Identifier: Apache-2.0
use crate::Verdict;

#[derive(Debug)]
pub enum Input {
  Transient,
  Fatal,
  Recalculating,
  Clear,
}

pub fn decide(evidence: Input, blocked: bool, exhausted: bool) -> Verdict {
  match evidence {
    | Input::Fatal => Verdict::Error,
    | _ if blocked => Verdict::Failure,
    | Input::Clear if !exhausted => Verdict::Success,
    | _ => Verdict::Pending,
  }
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

/// These status endpoints can refuse a write after the PR head moves.
pub fn refused_status(diagnostic: &str) -> bool {
  let message = diagnostic.to_ascii_lowercase();
  message.contains("http 404") || message.contains("http 422")
}
