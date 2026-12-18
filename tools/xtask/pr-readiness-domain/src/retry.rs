// SPDX-License-Identifier: Apache-2.0

/// One GitHub API call. A read can be repeated. A status write cannot, because a write whose
/// response was lost may still land, and `Delivery` tracks that instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Call {
  Read,
  Write,
}

/// How one attempt ended without a usable response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
  /// The client stopped waiting at the call's timeout.
  TimedOut,
  /// GitHub reported a rate limit, a server error or an incomplete body. Retrying within seconds
  /// deepens a secondary rate limit, so the next scheduled sweep reads again.
  Transient,
  /// A permission or response contract violation. Repeating it cannot change the answer.
  Fatal,
}

/// The attempts of one read, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attempt {
  First,
  Second,
  Third,
}

/// GitHub ends an API request after about 10 s. A read waits 2 s more for `gh` start-up and
/// transfer. A write keeps its 3 s, which the correction reserve is sized for.
pub fn timeout_ms(call: Call) -> u64 {
  match call {
    | Call::Read => 12_000,
    | Call::Write => 3_000,
  }
}

/// The attempt after a failed one and the wait before it, or `None` when the failure is final.
/// Only a timed out read is repeated, at most twice, after 1 s and then 2 s.
pub fn retry(call: Call, failure: Failure, attempt: Attempt) -> Option<(Attempt, u64)> {
  match (call, failure, attempt) {
    | (Call::Read, Failure::TimedOut, Attempt::First) => Some((Attempt::Second, 1_000)),
    | (Call::Read, Failure::TimedOut, Attempt::Second) => Some((Attempt::Third, 2_000)),
    | _ => None,
  }
}
