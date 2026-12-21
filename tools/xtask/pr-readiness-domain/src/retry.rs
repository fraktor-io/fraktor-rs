// SPDX-License-Identifier: Apache-2.0

use retry_backoff_domain::{clamp_delay, next_step_delay};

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
/// A timed-out read or a transiently refused write gets at most two retries (`1s -> 2s` cap),
/// delegating its bounded exponential backoff steps to [`retry_backoff_domain`].
pub fn retry(call: Call, failure: Failure, attempt: Attempt) -> Option<(Attempt, u64)> {
  match (call, failure, attempt) {
    | (Call::Read, Failure::TimedOut, Attempt::First) | (Call::Write, Failure::RetryableRefusal, Attempt::First) => {
      Some((Attempt::Second, clamp_delay(1_000, 2_000)))
    },
    | (Call::Read, Failure::TimedOut, Attempt::Second) | (Call::Write, Failure::RetryableRefusal, Attempt::Second) => {
      let first = clamp_delay(1_000, 2_000);
      Some((Attempt::Third, next_step_delay(first, 2_000, 2)))
    },
    | _ => None,
  }
}
