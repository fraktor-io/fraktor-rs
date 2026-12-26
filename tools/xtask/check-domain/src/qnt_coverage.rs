// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask qnt-coverage`: which names mark a mutant, which declared variants count, and
//! the percentage (#3006).

/// The code of a word without a letter. A word is packed eight bits for each letter below a leading
/// 1, so words of different lengths never share a code.
const EMPTY_WORD: u64 = 1;

/// A word of seven letters or more keeps its code. It is longer than every marker.
const LONG_WORD: u64 = 0x0100_0000_0000_0000;

const BUG: u64 = 0x0162_7567;
const MUTANT: u64 = 0x0001_6d75_7461_6e74;
const BROKEN: u64 = 0x0001_6272_6f6b_656e;

#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
fn is_upper(byte: u8) -> bool {
  byte >= b'A' && byte <= b'Z'
}

#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
fn is_lower_or_digit(byte: u8) -> bool {
  (byte >= b'a' && byte <= b'z') || (byte >= b'0' && byte <= b'9')
}

/// Whether `byte` belongs to the same word as the byte before it, in camel or snake case.
fn joins(before: u8, byte: u8) -> bool {
  if is_upper(byte) {
    is_upper(before)
  } else {
    is_lower_or_digit(byte) && (is_upper(before) || is_lower_or_digit(before))
  }
}

fn with_letter(word: u64, byte: u8) -> u64 {
  if word >= LONG_WORD {
    return word;
  }
  let letter = if is_upper(byte) { byte + 32 } else { byte };
  word * 256 + letter as u64
}

fn is_marker(word: u64) -> bool {
  word == BUG || word == MUTANT || word == BROKEN
}

/// Whether a name has `bug`, `mutant` or `broken` as a whole word of its camel or snake case.
///
/// The manifest has no field for mutants, so the names are all there is. `Debug` is one word and
/// does not match. A mutant without such a word, as `initForgetsToWakeUp`, is taken for a correct
/// trace.
pub fn names_mutant(name: &[u8]) -> bool {
  let mut word = EMPTY_WORD;
  let mut before = 0;
  let mut at = 0;
  while at < name.len() {
    let byte = name[at];
    if !joins(before, byte) {
      if is_marker(word) {
        return true;
      }
      word = EMPTY_WORD;
    }
    word = with_letter(word, byte);
    before = byte;
    at += 1;
  }
  is_marker(word)
}

/// How one declared variant or action counts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VariantVerdict {
  /// Named as a mutant: only the skipped traces can hold it.
  Excluded,
  Reached,
  Missed,
}

pub fn variant_verdict(mutant: bool, observed: bool) -> VariantVerdict {
  if mutant {
    VariantVerdict::Excluded
  } else if observed {
    VariantVerdict::Reached
  } else {
    VariantVerdict::Missed
  }
}

/// Where the actions of a spec are read from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActionOrigin {
  /// Nothing in the spec or its traces names the actions.
  Unknown,
  /// A variable such as `lastAction` whose type is a sum.
  Variable,
  /// `mbt::actionTaken` against the actions that the `any { .. }` blocks offer.
  ActionTaken,
}

/// A variable that names the last action wins over the name that `quint run --mbt` records.
pub fn action_origin(has_variable: bool, has_taken: bool, has_offered: bool) -> ActionOrigin {
  if has_variable {
    ActionOrigin::Variable
  } else if has_taken && has_offered {
    ActionOrigin::ActionTaken
  } else {
    ActionOrigin::Unknown
  }
}

/// Coverage in tenths of a percent, rounded down so that 1000 means that nothing is missed. There
/// is none without a trace, without a declared variant, or when more are hit than declared.
pub fn coverage_tenths(measured: bool, hit: u64, declared: u64) -> Option<u32> {
  if !measured || declared == 0 || hit > declared {
    return None;
  }
  let scaled = hit as u128 * 1000;
  Some((scaled / declared as u128) as u32)
}
