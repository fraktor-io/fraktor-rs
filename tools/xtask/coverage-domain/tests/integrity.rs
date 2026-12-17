// SPDX-License-Identifier: Apache-2.0
use coverage_domain::{accept, aligned, union};

#[test]
fn all_gate_inputs_are_required() {
  for mask in 0..16 {
    assert_eq!(accept(mask & 1 != 0, mask & 2 != 0, mask & 4 != 0, mask & 8 != 0), mask == 3);
  }
  assert!(aligned(true, true, true));
  assert!(!aligned(false, true, true));
  assert!(!aligned(true, false, true));
  assert!(!aligned(true, true, false));
}

#[test]
fn a_missed_line_stays_in_the_union() {
  assert!(!union(false, false));
  assert!(union(true, false));
  assert!(union(false, true));
}
