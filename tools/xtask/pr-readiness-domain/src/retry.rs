// SPDX-License-Identifier: Apache-2.0

/// A write with a lost response may still land. Only an explicit refusal permits a retry.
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
  /// GitHub explicitly refused a write with a retryable HTTP response.
  RetryableRefusal,
  /// Other transient errors, including uncertain write outcomes, wait for the next sweep.
  Transient,
  /// A permission or response contract violation. Repeating it cannot change the answer.
  Fatal,
}

/// The attempts of one call, in order.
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
/// A timed-out read or a transiently refused write gets at most two retries.
pub fn retry(call: Call, failure: Failure, attempt: Attempt) -> Option<(Attempt, u64)> {
  match (call, failure, attempt) {
    | (Call::Read, Failure::TimedOut, _) | (Call::Write, Failure::RetryableRefusal, _) => match attempt {
      | Attempt::First => Some((Attempt::Second, 1_000)),
      | Attempt::Second => Some((Attempt::Third, 2_000)),
      | Attempt::Third => None,
    },
    | _ => None,
  }
}
