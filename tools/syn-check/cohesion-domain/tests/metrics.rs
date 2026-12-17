// SPDX-License-Identifier: Apache-2.0
use cohesion_domain::{FLAT_LIMIT, PREFIX_LIMIT, contributions, rejects};

#[test]
fn each_leaf_contributes_to_every_token_boundary() {
  assert!(contributions("dead_letter_log", false, false).eq(["-", "dead", "dead_letter"]));
  assert!(contributions("fsm", false, false).eq(["-"]));
  assert!(contributions("mod", false, false).next().is_none());
  assert!(contributions("fsm_test", true, false).next().is_none());
  assert!(contributions("fsm", false, true).next().is_none());
}

#[test]
fn both_limits_require_exact_locks_only_for_excess() {
  for limit in [FLAT_LIMIT, PREFIX_LIMIT] {
    for count in 0..=limit + 2 {
      assert_eq!(rejects(count, limit, None), count > limit);
      for cap in 0..=limit + 2 {
        assert_eq!(!rejects(count, limit, Some(cap)), count > limit && count == cap);
      }
    }
  }
}
