// SPDX-License-Identifier: Apache-2.0
//! The work a pass over the source may spend on its input.

/// Character examinations a pass may spend per character of its input: the triple-quote pass per
/// character of the file, and the declaration scan per character of the line. A pass stops at the
/// first examination past the bound, so the work on a file is linear in its length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepsPerCharacter(usize);

impl StepsPerCharacter {
  /// The bound the ledger reads with. No line of the Pekko v2.0.0 sources needs more than six.
  pub const LEDGER: Self = Self(8);

  /// A bound of `steps` examinations per character; `None` for zero, which would allow none.
  pub fn new(steps: usize) -> Option<Self> {
    (steps > 0).then_some(Self(steps))
  }

  /// The number of examinations allowed per character.
  pub fn get(self) -> usize {
    self.0
  }
}

/// Whether `steps` examinations stay within a bound of `steps_per_character` per character of an
/// input of `chars` characters, rounded down to whole groups of `steps_per_character` steps.
/// `steps_per_character` is never zero (`StepsPerCharacter::new`).
pub(crate) fn within_bound(steps: usize, chars: usize, steps_per_character: usize) -> bool {
  steps / steps_per_character <= chars
}

#[cfg(test)]
#[path = "bound_test.rs"]
mod tests;
