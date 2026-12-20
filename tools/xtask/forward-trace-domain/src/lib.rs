// SPDX-License-Identifier: Apache-2.0
//! The trace rules of `specs/forward/`, whose schema is `docs/design/config-forward-specs.md`
//! (#1001, #1774). The decisions over enums, booleans, and bytes and the anchor and name scans are
//! proven in the Lean target `ForwardTrace`. The remaining text-to-fact functions are covered by
//! tests.
#![no_std]
mod status;
pub use status::Status;
mod status_word;
pub use status_word::StatusWord;
mod status_tags;
pub use status_tags::StatusTags;
mod status_verdict;
pub use status_verdict::StatusVerdict;
mod ref_form;
pub use ref_form::RefForm;
mod ref_verdict;
pub use ref_verdict::RefVerdict;
mod presence;
pub use presence::Presence;
mod link_verdict;
pub use link_verdict::LinkVerdict;

/// The Lightbend `config` tag every upstream reference is pinned to.
pub const UPSTREAM_TAG: &[u8] = b"v1.4.9";

const HOCON_PREFIX: &[u8] = b"HOCON.md#";
const SUITE_SEPARATOR: &[u8] = b".scala::";

/// Exactly one `@status:` tag, naming `forward-draft` or `reviewed`.
pub fn check_status(tags: StatusTags) -> StatusVerdict {
  match tags {
    | StatusTags::One(StatusWord::ForwardDraft) => StatusVerdict::Accepted(Status::ForwardDraft),
    | StatusTags::One(StatusWord::Reviewed) => StatusVerdict::Accepted(Status::Reviewed),
    | StatusTags::One(StatusWord::ReverseDraft) => StatusVerdict::ReverseDraft,
    | StatusTags::One(StatusWord::Other) => StatusVerdict::Unknown,
    | StatusTags::Missing => StatusVerdict::Missing,
    | StatusTags::Several => StatusVerdict::Several,
  }
}

/// A reference is well formed when it takes one of the two forms, every part in it is, and it is
/// pinned to [`UPSTREAM_TAG`].
pub fn check_ref(form: RefForm, pinned: bool) -> RefVerdict {
  match form {
    | RefForm::Unknown => RefVerdict::UnknownForm,
    | RefForm::Hocon { anchor } => {
      if !pinned {
        RefVerdict::Unpinned
      } else if !anchor {
        RefVerdict::BadAnchor
      } else {
        RefVerdict::WellFormed
      }
    },
    | RefForm::Suite { suite, case_name } => {
      if !pinned {
        RefVerdict::Unpinned
      } else if !suite {
        RefVerdict::BadSuite
      } else if !case_name {
        RefVerdict::BadCase
      } else {
        RefVerdict::WellFormed
      }
    },
  }
}

/// Every scenario in `scenarios.feature` has a links entry and every links entry names a scenario
/// there. `quint` holds when the entry has `quint_runs` or a `quint_excluded_reason`.
pub fn check_links(found_in: Presence, quint: bool) -> LinkVerdict {
  match found_in {
    | Presence::Feature => LinkVerdict::Unlinked,
    | Presence::Links => LinkVerdict::Orphan,
    | Presence::Both if quint => LinkVerdict::Linked,
    | Presence::Both => LinkVerdict::NoQuint,
  }
}

/// A byte of a GitHub heading anchor: a lowercase ASCII letter, a digit, `-`, or `_`.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn anchor_byte(byte: u8) -> bool {
  (byte >= b'a' && byte <= b'z') || (byte >= b'0' && byte <= b'9') || byte == b'-' || byte == b'_'
}

/// The first byte of a suite name: an uppercase ASCII letter.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn suite_start(byte: u8) -> bool {
  byte >= b'A' && byte <= b'Z'
}

/// The first byte of a test case name: an ASCII letter or `_`.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn ident_start(byte: u8) -> bool {
  suite_start(byte) || byte == b'_' || (byte >= b'a' && byte <= b'z')
}

/// A later byte of a suite or test case name: one that may begin a case, or an ASCII digit.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn ident_continue(byte: u8) -> bool {
  ident_start(byte) || (byte >= b'0' && byte <= b'9')
}

/// The word of one `@status:<word>` tag.
pub fn parse_status(word: &[u8]) -> StatusWord {
  match word {
    | b"forward-draft" => StatusWord::ForwardDraft,
    | b"reviewed" => StatusWord::Reviewed,
    | b"reverse-draft" => StatusWord::ReverseDraft,
    | _ => StatusWord::Other,
  }
}

/// Decide one `upstream_sources` entry, such as `HOCON.md#self-referential-substitutions@v1.4.9`
/// or `ConfigSubstitutionTest.scala::substSelfReference@v1.4.9`.
pub fn upstream_ref(text: &[u8]) -> RefVerdict {
  let (body, tag) = match text.iter().rposition(|byte| *byte == b'@') {
    | Some(at) => (&text[..at], Some(&text[at + 1..])),
    | None => (text, None),
  };
  check_ref(scan_ref_form(body), tag == Some(UPSTREAM_TAG))
}

fn slice_eq_at(bytes: &[u8], offset: usize, pattern: &[u8]) -> bool {
  if offset > bytes.len() || bytes.len() - offset < pattern.len() {
    return false;
  }
  let mut i = 0;
  while i < pattern.len() {
    if bytes[offset + i] != pattern[i] {
      return false;
    }
    i += 1;
  }
  true
}

#[expect(clippy::len_zero, reason = "Aeneas extracts Slice::len directly without Slice::is_empty")]
fn find_slice(bytes: &[u8], pattern: &[u8]) -> Option<usize> {
  if pattern.len() == 0 || bytes.len() < pattern.len() {
    return None;
  }
  let limit = bytes.len() - pattern.len();
  let mut i = 0;
  while i <= limit {
    if slice_eq_at(bytes, i, pattern) {
      return Some(i);
    }
    i += 1;
  }
  None
}

fn scan_anchor(bytes: &[u8], start: usize, end: usize) -> bool {
  if end > bytes.len() || start >= end {
    return false;
  }
  let mut i = start;
  while i < end {
    if !anchor_byte(bytes[i]) {
      return false;
    }
    i += 1;
  }
  true
}

fn name(bytes: &[u8], start: usize, end: usize, suite: bool) -> bool {
  if end > bytes.len() || start >= end {
    return false;
  }
  let first = bytes[start];
  let first_ok = if suite { suite_start(first) } else { ident_start(first) };
  if !first_ok {
    return false;
  }
  let mut i = start + 1;
  while i < end {
    if !ident_continue(bytes[i]) {
      return false;
    }
    i += 1;
  }
  true
}

fn scan_ref_form(body: &[u8]) -> RefForm {
  if slice_eq_at(body, 0, HOCON_PREFIX) {
    return RefForm::Hocon { anchor: scan_anchor(body, HOCON_PREFIX.len(), body.len()) };
  }
  match find_slice(body, SUITE_SEPARATOR) {
    | Some(at) => RefForm::Suite {
      suite:     name(body, 0, at, true),
      case_name: name(body, at + SUITE_SEPARATOR.len(), body.len(), false),
    },
    | None => RefForm::Unknown,
  }
}
