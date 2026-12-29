// SPDX-License-Identifier: Apache-2.0
use crate_boundary_domain::maturity::{classify, Coverage, Layers, Maturity};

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
fn the_halfway_boundary_holds_at_the_largest_suite_count() {
  let below = covered(u32::MAX / 2, u32::MAX);
  let above = covered(u32::MAX / 2 + 1, u32::MAX);
  assert_eq!(classify(Layers::Bundled, below, u32::MAX), Maturity::Beta);
  assert_eq!(classify(Layers::Bundled, above, u32::MAX), Maturity::Usable);
  assert_eq!(classify(Layers::Bundled, covered(u32::MAX, 0), 5), Maturity::Beta);
}
