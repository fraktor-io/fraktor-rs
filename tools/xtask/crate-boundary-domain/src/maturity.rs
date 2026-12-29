// SPDX-License-Identifier: Apache-2.0
//! The maturity level of a crate group. The page prints the same constants that `classify` uses.

/// The lowest share of green reference suites for `Usable`.
pub const USABLE_COVERAGE_PERCENT: u64 = 50;
/// The lowest number of runnable examples for `Usable`.
pub const USABLE_EXAMPLES: u32 = 5;
/// The lowest number of runnable examples for `Beta`.
pub const BETA_EXAMPLES: u32 = 1;

/// From the most to the least mature, which is the order of the rows on the page.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Maturity {
  Usable,
  Beta,
  InProgress,
  DomainOnly,
}

/// What the crates of a group provide.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Layers {
  /// Only a `domain` crate.
  DomainOnly,
  /// Crates beyond `domain`, but no `bundle`.
  Partial,
  /// A `bundle` crate, the entry point for applications.
  Bundled,
}

/// The number of reference suites that count for a group, and how many of them are green.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Coverage {
  pub green: u32,
  pub counted: u32,
}

/// Select the first level whose rule the group meets in the crate status matrix.
pub fn classify(layers: Layers, coverage: Coverage, examples: u32) -> Maturity {
  match layers {
    | Layers::DomainOnly => Maturity::DomainOnly,
    | Layers::Partial => Maturity::InProgress,
    | Layers::Bundled if examples < BETA_EXAMPLES => Maturity::InProgress,
    | Layers::Bundled => {
      let covered = coverage.counted > 0
        && u64::from(coverage.green) * 100 >= u64::from(coverage.counted) * USABLE_COVERAGE_PERCENT;
      if covered && examples >= USABLE_EXAMPLES {
        Maturity::Usable
      } else {
        Maturity::Beta
      }
    },
  }
}
