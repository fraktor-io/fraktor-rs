// SPDX-License-Identifier: Apache-2.0
//! The maturity level of a crate group. The page prints the same constants that `classify` uses.

#[cfg(test)]
#[path = "maturity_test.rs"]
mod tests;

/// The lowest share of green reference suites for `Usable`.
pub(super) const USABLE_COVERAGE_PERCENT: u32 = 50;
/// The lowest number of runnable examples for `Usable`.
pub(super) const USABLE_EXAMPLES: u32 = 5;
/// The lowest number of runnable examples for `Beta`.
pub(super) const BETA_EXAMPLES: u32 = 1;

/// From the most to the least mature, which is the order of the rows on the page.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Maturity {
  Usable,
  Beta,
  InProgress,
  DomainOnly,
}

/// What the crates of a group provide.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Layers {
  /// Only a `domain` crate.
  DomainOnly,
  /// Crates beyond `domain`, but no `bundle`.
  Partial,
  /// A `bundle` crate, the entry point for applications.
  Bundled,
}

/// The number of reference suites that count for a group, and how many of them are green.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct Coverage {
  pub(super) green: u32,
  pub(super) counted: u32,
}

impl Coverage {
  /// Rounded down, so 100 means that every suite is green. `None` when no suite counts.
  pub(super) fn percent(self) -> Option<u32> {
    (self.green * 100).checked_div(self.counted)
  }
}

pub(super) fn classify(layers: Layers, coverage: Coverage, examples: u32) -> Maturity {
  match layers {
    | Layers::DomainOnly => Maturity::DomainOnly,
    | Layers::Partial => Maturity::InProgress,
    | Layers::Bundled if examples < BETA_EXAMPLES => Maturity::InProgress,
    | Layers::Bundled => {
      let covered = coverage.percent().is_some_and(|percent| percent >= USABLE_COVERAGE_PERCENT);
      if covered && examples >= USABLE_EXAMPLES {
        Maturity::Usable
      } else {
        Maturity::Beta
      }
    },
  }
}
