// SPDX-License-Identifier: Apache-2.0
//! The accept and reject rules of the reader, apart from the text they are read from.

/// What the lines before tell about the line being read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Carry {
  /// The line before ended in `+` without opening a declaration.
  pub(crate) ended_with_plus:       bool,
  /// The line before began a declaration subject that a keyword on this line could complete.
  pub(crate) can_continue_decl:     bool,
  /// The line before ended in a heading keyword whose brace may open this line.
  pub(crate) ended_with_heading_kw: bool,
}

/// How many declaration sites a stretch of a line holds, as far as the rules ask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Sites {
  None,
  One,
  Several,
}

impl Sites {
  pub(crate) fn of(count: usize) -> Self {
    match count {
      | 0 => Sites::None,
      | 1 => Sites::One,
      | _ => Sites::Several,
    }
  }
}

/// Whether there is a declaration site.
fn any(sites: Sites) -> bool {
  !matches!(sites, Sites::None)
}

/// The facts about one line that decide whether the reader reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LineFacts {
  /// The declaration sites on the line.
  pub(crate) declarations:          Sites,
  /// A heading or a case opens the line.
  pub(crate) matched:               bool,
  /// The line starts with what completes a declaration begun on the line before.
  pub(crate) continuation:          bool,
  /// The line starts with `{`.
  pub(crate) opens_with_brace:      bool,
  /// The line starts with `it should "`.
  pub(crate) it_should_quote:       bool,
  /// A declaration keyword with its brace is left after the heading or case, or anywhere on a
  /// line without one.
  pub(crate) residual_keyword:      bool,
  /// The declaration sites after the heading or case.
  pub(crate) residual_declarations: Sites,
}

/// Whether the line declares something the reader does not read: more declarations than the
/// heading or case it reads, a declaration split over lines, or a declaration after the one read.
pub(crate) fn line_unread(facts: LineFacts, carry: Carry) -> bool {
  let more_than_read = match facts.declarations {
    | Sites::Several => true,
    | Sites::One => !facts.matched,
    | Sites::None => false,
  };
  more_than_read
    || (carry.ended_with_plus && (facts.matched || any(facts.declarations) || facts.continuation))
    || (carry.can_continue_decl && facts.continuation)
    || (carry.ended_with_heading_kw && facts.opens_with_brace)
    || (!facts.matched && facts.it_should_quote)
    || facts.residual_keyword
    || (facts.matched && any(facts.residual_declarations))
}

/// Whether `word`, written between `in` and the brace of a case body, is one the reader counts:
/// exactly `assertAllStagesStopped`. Pekko's `StreamTestKit.assertAllStagesStopped` runs the block
/// it is given once, so `"name" in assertAllStagesStopped {` declares the one case `name`. Every
/// other word (`new`, `pending`, a helper that may declare cases) leaves the line unread.
pub(crate) fn counted_wrapper(word: &[u8]) -> bool {
  let wrapper: &[u8] = b"assertAllStagesStopped";
  if word.len() != wrapper.len() {
    return false;
  }
  let mut i = 0;
  while i < wrapper.len() {
    if word[i] != wrapper[i] {
      return false;
    }
    i += 1;
  }
  true
}

/// What the cases of a file come to once every line is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FileOutcome {
  Read,
  DeclaredTwice,
  NoCase,
}

/// The outcome of a file with `found` cases, `distinct` of them different.
pub(crate) fn file_outcome(found: usize, distinct: usize) -> FileOutcome {
  if distinct != found {
    FileOutcome::DeclaredTwice
  } else if distinct == 0 {
    FileOutcome::NoCase
  } else {
    FileOutcome::Read
  }
}
