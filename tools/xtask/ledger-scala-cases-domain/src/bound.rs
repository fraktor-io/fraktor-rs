// SPDX-License-Identifier: Apache-2.0
//! The work the declaration scan may spend on a line.

/// Character examinations the scan may spend per character of the line.
pub(crate) const STEPS_PER_CHARACTER: usize = 8;

/// Whether `steps` examinations stay within the bound for a line of `chars` characters: at most
/// `STEPS_PER_CHARACTER` per character, rounded down to whole groups of that many steps.
pub(crate) fn within_bound(steps: usize, chars: usize) -> bool {
  steps / STEPS_PER_CHARACTER <= chars
}
