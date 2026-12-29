// SPDX-License-Identifier: Apache-2.0
use super::*;

fn covered(green: u32, counted: u32) -> Coverage {
  Coverage { green, counted }
}

#[test]
fn a_bundle_with_enough_green_suites_and_examples_is_usable() {
  assert_eq!(classify(Layers::Bundled, covered(50, 100), 5), Maturity::Usable);
  assert_eq!(classify(Layers::Bundled, covered(100, 100), 36), Maturity::Usable);
}

#[test]
fn one_condition_below_its_threshold_makes_a_bundle_beta() {
  assert_eq!(classify(Layers::Bundled, covered(49, 100), 5), Maturity::Beta);
  assert_eq!(classify(Layers::Bundled, covered(499, 1000), 5), Maturity::Beta);
  assert_eq!(classify(Layers::Bundled, covered(100, 100), 4), Maturity::Beta);
  assert_eq!(classify(Layers::Bundled, covered(0, 100), 1), Maturity::Beta);
}

#[test]
fn a_bundle_without_reference_suites_is_at_most_beta() {
  assert_eq!(classify(Layers::Bundled, covered(0, 0), 100), Maturity::Beta);
}

#[test]
fn a_bundle_without_examples_is_in_progress() {
  assert_eq!(classify(Layers::Bundled, covered(100, 100), 0), Maturity::InProgress);
}

#[test]
fn a_group_without_a_bundle_stays_at_the_lowest_level() {
  assert_eq!(classify(Layers::Partial, covered(100, 100), 100), Maturity::InProgress);
  assert_eq!(classify(Layers::DomainOnly, covered(100, 100), 100), Maturity::DomainOnly);
}

#[test]
fn a_percentage_is_rounded_down_and_absent_without_suites() {
  assert_eq!(covered(0, 0).percent(), None);
  assert_eq!(covered(0, 3).percent(), Some(0));
  assert_eq!(covered(2, 3).percent(), Some(66));
  assert_eq!(covered(999, 1000).percent(), Some(99));
  assert_eq!(covered(3, 3).percent(), Some(100));
}
