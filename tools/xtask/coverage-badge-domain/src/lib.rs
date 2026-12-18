// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Line-coverage badge decisions: the percentage in tenths and its shields.io color tier.

/// Larger line totals are rejected so that `covered * 1000` cannot overflow `u64`.
pub const MAX_LINES: u64 = 1_000_000_000_000_000;

/// Why a line total cannot become a badge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
  /// `LF == 0`: there is no line to measure.
  NoLines,
  /// `LH > LF`: more lines are covered than exist.
  CoveredExceedsTotal,
  /// `LF > MAX_LINES`.
  TooManyLines,
}

/// The shields.io color tiers, lowest first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Color {
  /// Below 50.0%.
  Red,
  /// From 50.0%.
  Orange,
  /// From 60.0%.
  Yellow,
  /// From 70.0%.
  YellowGreen,
  /// From 80.0%.
  Green,
  /// From 90.0%.
  BrightGreen,
}

/// `covered / total` in tenths of a percent, rounded half up (`784` means `78.4%`).
pub fn tenths(covered: u64, total: u64) -> Result<u64, Rejection> {
  if total == 0 {
    return Err(Rejection::NoLines);
  }
  if covered > total {
    return Err(Rejection::CoveredExceedsTotal);
  }
  if total > MAX_LINES {
    return Err(Rejection::TooManyLines);
  }
  let scaled = covered * 1000;
  let quotient = scaled / total;
  let remainder = scaled % total;
  if remainder >= total - remainder {
    Ok(quotient + 1)
  } else {
    Ok(quotient)
  }
}

/// The tier of a rounded percentage, so the color always agrees with the message.
pub fn color(rounded: u64) -> Color {
  if rounded >= 900 {
    Color::BrightGreen
  } else if rounded >= 800 {
    Color::Green
  } else if rounded >= 700 {
    Color::YellowGreen
  } else if rounded >= 600 {
    Color::Yellow
  } else if rounded >= 500 {
    Color::Orange
  } else {
    Color::Red
  }
}
