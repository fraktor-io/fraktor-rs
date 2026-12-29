// SPDX-License-Identifier: Apache-2.0
use coverage_domain::{accept, aligned, lines_agree, shared_site, union, wrapped};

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

#[test]
fn only_a_sole_declaration_in_a_macro_body_shares_its_site() {
  assert!(shared_site(true, true));
  assert!(!shared_site(false, true));
  assert!(!shared_site(true, false));
  assert!(!shared_site(false, false));
}

#[test]
fn only_exa_scale_counts_are_wrapped() {
  for exponent in 0..18 {
    assert!(!wrapped(exponent));
  }
  assert!(wrapped(18));
}

#[test]
fn a_wrapped_count_relaxes_only_the_hit_bit() {
  let states = [None, Some(false), Some(true)];
  for file in states {
    for function in states {
      let strict = file == function;
      assert_eq!(lines_agree(file, function, false), strict);
      assert_eq!(lines_agree(file, function, true), file.is_some() == function.is_some());
    }
  }
}
