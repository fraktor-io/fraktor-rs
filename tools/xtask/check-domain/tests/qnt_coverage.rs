// SPDX-License-Identifier: Apache-2.0
use check_domain::qnt_coverage::{
  action_origin, coverage_tenths, names_mutant, variant_verdict, ActionOrigin, VariantVerdict,
};

#[test]
fn a_mutant_is_told_by_whole_words() {
  for name in [
    "mutant/KeepRef",
    "init_mutantSharedStep",
    "init__brokenStep",
    "stepBugLooksAtNewest",
    "CapMutant",
    "BUG",
    "x2Bug",
    "é_bug",
  ] {
    assert!(names_mutant(name.as_bytes()), "{name}");
  }
  for name in
    ["", "startLoggersPublishesDebugTest", "init", "debugStep", "mutants", "bug2", "BUGStep", "bu_g", "brokenx"]
  {
    assert!(!names_mutant(name.as_bytes()), "{name}");
  }
}

#[test]
fn a_mutant_variant_never_counts() {
  assert_eq!([variant_verdict(true, false), variant_verdict(true, true)], [VariantVerdict::Excluded; 2]);
  assert_eq!(variant_verdict(false, true), VariantVerdict::Reached);
  assert_eq!(variant_verdict(false, false), VariantVerdict::Missed);
}

#[test]
fn the_action_variable_wins() {
  assert_eq!(action_origin(true, true, true), ActionOrigin::Variable);
  assert_eq!(action_origin(false, true, true), ActionOrigin::ActionTaken);
  assert_eq!([action_origin(false, false, true), action_origin(false, true, false)], [ActionOrigin::Unknown; 2]);
}

#[test]
fn percentages_are_rounded_down() {
  assert_eq!(coverage_tenths(true, 2, 3), Some(666));
  assert_eq!(coverage_tenths(true, u64::MAX - 1, u64::MAX), Some(999));
  assert_eq!(coverage_tenths(true, u64::MAX, u64::MAX), Some(1000));
  assert_eq!([coverage_tenths(true, 0, 0), coverage_tenths(true, 4, 3), coverage_tenths(false, 1, 1)], [None; 3]);
}
