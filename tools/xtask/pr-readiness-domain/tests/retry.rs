// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::{admits, retry, slot_ms, timeout_ms, Attempt, Call, Failure, SLOT_MS};

const FAILURES: [Failure; 4] = [Failure::TimedOut, Failure::RetryableRefusal, Failure::Transient, Failure::Fatal];
const ATTEMPTS: [Attempt; 3] = [Attempt::First, Attempt::Second, Attempt::Third];

#[test]
fn only_timed_out_reads_and_transiently_refused_writes_are_repeated() {
  for call in [Call::Read, Call::Write] {
    for failure in FAILURES {
      for attempt in ATTEMPTS {
        let repeated = retry(call, failure, attempt).is_some();
        let expected =
          matches!((call, failure), (Call::Read, Failure::TimedOut) | (Call::Write, Failure::RetryableRefusal))
            && attempt != Attempt::Third;
        assert_eq!(repeated, expected, "{call:?} {failure:?} {attempt:?}");
      }
    }
  }
}

#[test]
fn a_read_ends_after_three_attempts_and_three_seconds_of_backoff() {
  let mut attempt = Attempt::First;
  let (mut attempts, mut waited) = (1, 0);
  while let Some((next, delay)) = retry(Call::Read, Failure::TimedOut, attempt) {
    (attempt, attempts, waited) = (next, attempts + 1, waited + delay);
  }
  assert_eq!((attempt, attempts, waited), (Attempt::Third, 3, 3_000));
  assert_eq!(retry(Call::Read, Failure::TimedOut, Attempt::Second), Some((Attempt::Third, 2_000)));
}

#[test]
fn a_read_waits_longer_than_a_write() {
  assert_eq!(timeout_ms(Call::Read), 12_000);
  assert_eq!(timeout_ms(Call::Write), 3_000);
  assert_eq!(slot_ms(Call::Write, 0), SLOT_MS);
  assert_eq!(slot_ms(Call::Read, 2_000), 15_000);
}

#[test]
fn a_read_attempt_is_admitted_against_its_own_slot() {
  let third = slot_ms(Call::Read, 2_000);
  assert!(admits(0, 385_000, third, 0, 0, false));
  assert!(!admits(0, 385_001, third, 0, 0, false));
  // A retry never takes the time reserved for corrections.
  assert!(admits(0, 381_000, third, 21, 0, false));
  assert!(!admits(0, 381_001, third, 21, 0, false));
  assert!(!admits(0, 0, u64::MAX, 0, 0, true));
}
