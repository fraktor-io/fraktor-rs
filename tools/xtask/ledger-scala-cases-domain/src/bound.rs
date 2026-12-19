// SPDX-License-Identifier: Apache-2.0
//! The work a pass over the source may spend on its input.

use core::cell::Cell;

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

/// The examinations the grammar may still spend on one line: `StepsPerCharacter` per character
/// of the line. Once spent, every examination reads as the end of the line, so every matcher
/// ends, and the reader reports the line instead of reading it.
pub(crate) struct Budget {
  chars:               usize,
  steps_per_character: usize,
  steps:               Cell<usize>,
  spent:               Cell<bool>,
}

impl Budget {
  pub(crate) fn new(chars: usize, bound: StepsPerCharacter) -> Self {
    Budget { chars, steps_per_character: bound.get(), steps: Cell::new(0), spent: Cell::new(false) }
  }

  /// The character at `i` of `s`, counted as one examination.
  pub(crate) fn get<'s>(&self, s: &'s [char], i: usize) -> Option<&'s char> {
    if self.spent.get() {
      return None;
    }
    let steps = self.steps.get() + 1;
    self.steps.set(steps);
    if !within_bound(steps, self.chars, self.steps_per_character) {
      self.spent.set(true);
      return None;
    }
    s.get(i)
  }

  pub(crate) fn spent(&self) -> bool {
    self.spent.get()
  }
}

#[cfg(test)]
#[path = "bound_test.rs"]
mod tests;
