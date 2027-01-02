// SPDX-License-Identifier: Apache-2.0
use check_domain::lean_omega::{limit_verdict, LimitVerdict};

#[test]
fn a_file_may_have_as_many_occurrences_as_its_limit() {
  for (count, limit) in [(0, 0), (0, 3), (2, 3), (3, 3), (0, usize::MAX), (usize::MAX, usize::MAX)] {
    assert_eq!(limit_verdict(count, Some(limit)), LimitVerdict::Within, "{count} of {limit}");
  }
}

#[test]
fn a_file_above_its_limit_keeps_the_allowed_occurrences() {
  for (count, allowed) in [(1, 0), (4, 3), (usize::MAX, 0), (usize::MAX, usize::MAX - 1)] {
    assert_eq!(limit_verdict(count, Some(allowed)), LimitVerdict::Exceeded { allowed }, "{count} of {allowed}");
  }
}

#[test]
fn a_file_without_an_entry_may_have_none() {
  assert_eq!(limit_verdict(0, None), LimitVerdict::Within);
  for count in [1, 2, usize::MAX] {
    assert_eq!(limit_verdict(count, None), LimitVerdict::Exceeded { allowed: 0 }, "{count}");
  }
}
