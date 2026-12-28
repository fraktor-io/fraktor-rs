// SPDX-License-Identifier: Apache-2.0

//! Indices of an environment list (`HOCON.md` "List values from environment variables").

#[cfg(test)]
#[path = "list_index_probe_test.rs"]
mod tests;

/// Names the variables `NAME_0`, `NAME_1`, ... that `${NAME[]}` reads, up to the first one that is
/// not set.
///
/// The caller looks up the variable of [`index`](Self::index) and reports to
/// [`record`](Self::record) whether it is set, until `index` returns `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ListIndexProbe {
  count: u64,
  closed: bool,
}

impl ListIndexProbe {
  /// A probe that asks for index 0 first.
  #[must_use]
  pub const fn new() -> Self {
    Self { count: 0, closed: false }
  }

  /// The index to look up next, or `None` after the probe has stopped.
  #[must_use]
  pub const fn index(self) -> Option<u64> {
    if self.closed {
      None
    } else {
      Some(self.count)
    }
  }

  /// Records whether the variable of the current index is set. A stopped probe does not change.
  ///
  /// The probe stops at the first variable that is not set. It also stops when `u64::MAX` variables
  /// were found.
  pub const fn record(&mut self, present: bool) {
    if !self.closed {
      if present {
        self.count += 1;
        self.closed = self.count == u64::MAX;
      } else {
        self.closed = true;
      }
    }
  }

  /// The number of variables found so far, which is the length of the list after the probe stopped.
  #[must_use]
  pub const fn count(self) -> u64 {
    self.count
  }
}
