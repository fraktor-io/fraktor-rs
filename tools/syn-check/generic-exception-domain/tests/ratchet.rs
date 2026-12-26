// SPDX-License-Identifier: Apache-2.0
use generic_exception_domain::{Verdict, judge, lock_grew};

#[test]
fn a_file_without_a_row_may_not_have_a_site() {
  assert_eq!(judge(0, None), Verdict::Clean);
  assert_eq!(judge(1, None), Verdict::Unlocked);
  assert_eq!(judge(u32::MAX, None), Verdict::Unlocked);
}

#[test]
fn a_row_must_equal_the_number_of_sites() {
  assert_eq!(judge(3, Some(3)), Verdict::Clean);
  assert_eq!(judge(4, Some(3)), Verdict::Growth);
  assert_eq!(judge(2, Some(3)), Verdict::Tighten);
  assert_eq!(judge(1, Some(0)), Verdict::Growth);
  assert_eq!(judge(u32::MAX, Some(u32::MAX)), Verdict::Clean);
}

#[test]
fn a_row_of_a_file_without_sites_is_stale() {
  assert_eq!(judge(0, Some(3)), Verdict::Stale);
  assert_eq!(judge(0, Some(0)), Verdict::Stale);
}

#[test]
fn only_a_larger_total_grows_the_lock() {
  assert!(lock_grew(5, 6));
  assert!(!lock_grew(5, 5));
  assert!(!lock_grew(5, 4));
  assert!(!lock_grew(u64::MAX, u64::MAX));
}
