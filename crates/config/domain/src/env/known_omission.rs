// SPDX-License-Identifier: Apache-2.0

//! How long an omission that one reference found holds for the next one (#3527).

/// The omission of a field, as the resolver remembers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnownOmission {
  /// Every later reference that shares its omissions finds the same.
  Shared,
  /// Only references that share nothing find the same, and only until a variable may have become visible.
  Private {
    /// How often a variable may have become visible before.
    exposures: u64,
    /// How many fields were being evaluated around the omitted one.
    visits: usize,
  },
}

impl KnownOmission {
  /// The omission that a reference has just found. `private_found` is the number of private omissions found while the
  /// field was evaluated. One of them makes the whole omission private.
  #[must_use]
  pub const fn found(shares: bool, private_found: u64, exposures: u64, visits: usize) -> Self {
    if shares && private_found == 0 {
      Self::Shared
    } else {
      Self::Private { exposures, visits }
    }
  }

  /// Whether a reference that stands in the given state finds the omission too, without another evaluation.
  #[must_use]
  pub const fn holds(self, shares: bool, now_exposures: u64, now_visits: usize) -> bool {
    match self {
      | Self::Shared => shares,
      | Self::Private { exposures, visits } => !shares && exposures == now_exposures && visits == now_visits,
    }
  }

  /// Whether the omission is private.
  #[must_use]
  pub const fn is_private(self) -> bool {
    matches!(self, Self::Private { .. })
  }
}
