// SPDX-License-Identifier: Apache-2.0
use coverage_badge_domain::{color, tenths, Color, Rejection, MAX_LINES};

#[test]
fn rounds_half_up_to_one_decimal() {
  assert_eq!(tenths(784, 1000), Ok(784));
  assert_eq!(tenths(7835, 10000), Ok(784));
  assert_eq!(tenths(7834, 10000), Ok(783));
  assert_eq!(tenths(1, 3), Ok(333));
  assert_eq!(tenths(2, 3), Ok(667));
  assert_eq!(tenths(0, 7), Ok(0));
  assert_eq!(tenths(7, 7), Ok(1000));
  assert_eq!(tenths(MAX_LINES, MAX_LINES), Ok(1000));
}

#[test]
fn rejects_inputs_that_are_not_a_coverage_ratio() {
  assert_eq!(tenths(0, 0), Err(Rejection::NoLines));
  assert_eq!(tenths(5, 0), Err(Rejection::NoLines));
  assert_eq!(tenths(4, 3), Err(Rejection::CoveredExceedsTotal));
  assert_eq!(tenths(u64::MAX, u64::MAX), Err(Rejection::TooManyLines));
  assert_eq!(tenths(0, MAX_LINES + 1), Err(Rejection::TooManyLines));
}

#[test]
fn tiers_change_exactly_at_each_ten_percent_boundary() {
  let tiers = [
    (0, Color::Red),
    (499, Color::Red),
    (500, Color::Orange),
    (599, Color::Orange),
    (600, Color::Yellow),
    (699, Color::Yellow),
    (700, Color::YellowGreen),
    (799, Color::YellowGreen),
    (800, Color::Green),
    (899, Color::Green),
    (900, Color::BrightGreen),
    (1000, Color::BrightGreen),
  ];
  for (rounded, expected) in tiers {
    assert_eq!(color(rounded), expected, "{rounded}");
  }
}

#[test]
fn a_ratio_that_rounds_onto_a_boundary_takes_the_upper_tier() {
  assert_eq!(tenths(8995, 10000).map(color), Ok(Color::BrightGreen));
  assert_eq!(tenths(8994, 10000).map(color), Ok(Color::Green));
}
