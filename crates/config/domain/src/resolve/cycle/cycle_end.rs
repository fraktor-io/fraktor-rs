// SPDX-License-Identifier: Apache-2.0

//! What a reference gives that closes a cycle which looking back did not break (#3568).

/// The end of a cycle at the reference that closes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CycleEnd {
  /// The reference reads its target as a field without a value.
  Omitted,
  /// The reference stays written, since the resolve keeps what it cannot resolve.
  StaysWritten,
  /// The resolve fails.
  Fails,
}

impl CycleEnd {
  /// Decides the end for a reference whose target is being evaluated and has nothing left below its current layer.
  ///
  /// An optional reference reads a missing value (`HOCON.md:714-717,849-853`). A lookup can also have read the whole
  /// value already, and hand on a reference that stands apart from the merge stack that it is copied to (`is_apart`).
  /// Nothing below it adds anything then, so a reference that leads back there finds a stack that has ended
  /// (`HOCON.md:738-746`), and no cycle.
  #[must_use]
  pub const fn decide(is_optional: bool, keeps_unresolved: bool, is_apart: bool) -> Self {
    if is_optional || is_apart {
      Self::Omitted
    } else if keeps_unresolved {
      Self::StaysWritten
    } else {
      Self::Fails
    }
  }
}
