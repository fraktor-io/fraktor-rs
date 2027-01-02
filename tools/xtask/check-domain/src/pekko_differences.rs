// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask pekko-differences`: which files `docs/pekko-differences/` may hold, which
//! entries are usable, and when a ported ledger node contradicts an open temporary difference
//! (#1827, #2164).

use alloc::{
  collections::BTreeSet,
  string::{String, ToString},
  vec::Vec,
};
use core::fmt;

/// What the file system has for the list of differences.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Place {
  /// The path of the list is a file.
  pub is_file:      bool,
  /// The retired `docs/pekko-differences.md` is still there.
  pub has_legacy:   bool,
  pub is_directory: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlaceFault {
  SingleFile,
  Legacy,
  Missing,
}

/// Names the first reason why the list cannot be read.
pub fn place_fault(place: Place) -> Option<PlaceFault> {
  if place.is_file {
    Some(PlaceFault::SingleFile)
  } else if place.has_legacy {
    Some(PlaceFault::Legacy)
  } else if !place.is_directory {
    Some(PlaceFault::Missing)
  } else {
    None
  }
}

fn is_name_start(byte: u8) -> bool {
  matches!(byte, b'a'..=b'z' | b'0'..=b'9')
}

fn is_name_part(byte: u8) -> bool {
  is_name_start(byte) || byte == b'-'
}

fn has_yaml_suffix(name: &[u8], stem: usize) -> bool {
  name[stem] == b'.'
    && name[stem + 1] == b'y'
    && name[stem + 2] == b'a'
    && name[stem + 3] == b'm'
    && name[stem + 4] == b'l'
}

/// Whether the name of a file is `[a-z0-9][a-z0-9-]*.yaml`.
pub fn is_entry_name(name: &[u8]) -> bool {
  if name.len() < 6 {
    return false;
  }
  let stem = name.len() - 5;
  if !has_yaml_suffix(name, stem) || !is_name_start(name[0]) {
    return false;
  }
  let mut at = 1;
  while at < stem {
    if !is_name_part(name[at]) {
      return false;
    }
    at += 1;
  }
  true
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChildVerdict {
  /// `README.md` or `README.ja.md`.
  Skipped,
  Entry,
  Stray,
}

/// Judges something in the directory of the list.
pub fn child_verdict(is_file: bool, is_readme: bool, has_entry_name: bool) -> ChildVerdict {
  match (is_file, is_readme, has_entry_name) {
    | (true, true, _) => ChildVerdict::Skipped,
    | (true, false, true) => ChildVerdict::Entry,
    | (true, false, false) | (false, _, _) => ChildVerdict::Stray,
  }
}

/// The value of a key, without the white space around it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldState {
  NotText,
  Blank,
  Filled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Field {
  Category,
  Topic,
  PekkoSource,
  CurrentBehavior,
  Issue,
  ResolutionPlan,
  Status,
}

/// The seven keys of an entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fields {
  pub category:         FieldState,
  pub topic:            FieldState,
  pub pekko_source:     FieldState,
  pub current_behavior: FieldState,
  pub issue:            FieldState,
  pub resolution_plan:  FieldState,
  pub status:           FieldState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldFault {
  NotText(Field),
  Blank(Field),
}

fn is_not_text(state: FieldState) -> bool {
  matches!(state, FieldState::NotText)
}

fn is_blank(state: FieldState) -> bool {
  matches!(state, FieldState::Blank)
}

/// Names the first key without a text, or else the first required one that is empty.
pub fn field_fault(fields: Fields) -> Option<FieldFault> {
  if is_not_text(fields.category) {
    Some(FieldFault::NotText(Field::Category))
  } else if is_not_text(fields.topic) {
    Some(FieldFault::NotText(Field::Topic))
  } else if is_not_text(fields.pekko_source) {
    Some(FieldFault::NotText(Field::PekkoSource))
  } else if is_not_text(fields.current_behavior) {
    Some(FieldFault::NotText(Field::CurrentBehavior))
  } else if is_not_text(fields.issue) {
    Some(FieldFault::NotText(Field::Issue))
  } else if is_not_text(fields.resolution_plan) {
    Some(FieldFault::NotText(Field::ResolutionPlan))
  } else if is_not_text(fields.status) {
    Some(FieldFault::NotText(Field::Status))
  } else if is_blank(fields.category) {
    Some(FieldFault::Blank(Field::Category))
  } else if is_blank(fields.topic) {
    Some(FieldFault::Blank(Field::Topic))
  } else if is_blank(fields.current_behavior) {
    Some(FieldFault::Blank(Field::CurrentBehavior))
  } else if is_blank(fields.issue) {
    Some(FieldFault::Blank(Field::Issue))
  } else if is_blank(fields.status) {
    Some(FieldFault::Blank(Field::Status))
  } else {
    None
  }
}

/// The optional key `api_visible`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApiVisible {
  Absent,
  False,
  Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StandingFault {
  /// The difference is gone, so its file goes too.
  Closed,
  ApiVisible,
}

/// Judges an entry whose seven fields are usable.
pub fn standing_fault(is_closed: bool, is_temporary: bool, api_visible: ApiVisible) -> Option<StandingFault> {
  if is_closed {
    return Some(StandingFault::Closed);
  }
  match (api_visible, is_temporary) {
    | (ApiVisible::Absent, _) | (ApiVisible::False, false) => None,
    | (ApiVisible::False, true) | (ApiVisible::Other, _) => Some(StandingFault::ApiVisible),
  }
}

/// A character of an issue field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IssueChar {
  Hash,
  Digit,
  Other,
}

/// Whether the text is `#` and a number, and nothing else.
pub fn is_issue(text: &[IssueChar]) -> bool {
  if text.len() < 2 || !matches!(text[0], IssueChar::Hash) {
    return false;
  }
  let mut at = 1;
  while at < text.len() {
    if !matches!(text[at], IssueChar::Digit) {
      return false;
    }
    at += 1;
  }
  true
}

/// An entry whose category is temporary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Temporary {
  pub is_open:     bool,
  pub names_issue: bool,
  /// An earlier temporary entry has the same issue and the same topic.
  pub is_repeated: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TemporaryFault {
  NotOpen,
  Issue,
  Repeated,
}

pub fn temporary_fault(entry: Temporary) -> Option<TemporaryFault> {
  if !entry.is_open {
    Some(TemporaryFault::NotOpen)
  } else if !entry.names_issue {
    Some(TemporaryFault::Issue)
  } else if entry.is_repeated {
    Some(TemporaryFault::Repeated)
  } else {
    None
  }
}

/// Whether a ledger node counts as ported although it refers to the issue of an open temporary
/// difference.
pub fn is_conflict(is_ported: bool, refers_to_issue: bool) -> bool {
  is_ported && refers_to_issue
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
  Consistent,
  Conflicting,
  /// The differences or the ledger cannot be used.
  Unusable,
}

/// The verdict of a run. `conflicts` is `None` when an input cannot be used.
pub fn run_verdict(conflicts: Option<usize>) -> Verdict {
  match conflicts {
    | None => Verdict::Unusable,
    | Some(0) => Verdict::Consistent,
    | Some(_) => Verdict::Conflicting,
  }
}

pub fn exit_code(verdict: Verdict) -> u8 {
  match verdict {
    | Verdict::Consistent => 0,
    | Verdict::Conflicting => 1,
    | Verdict::Unusable => 2,
  }
}

/// White space as `str.strip` and `\s` of Python see it.
fn is_space(character: char) -> bool {
  character.is_whitespace() || matches!(character, '\u{1c}'..='\u{1f}')
}

pub fn strip(text: &str) -> &str {
  text.trim_matches(is_space)
}

/// Whether the category is `一時的...`, or `temporary` at the end or before white space, `:` or a
/// parenthesis, in any case.
pub fn is_temporary_category(category: &str) -> bool {
  const ENGLISH: &str = "temporary";
  category.starts_with("一時的")
    || category.split_at_checked(ENGLISH.len()).is_some_and(|(word, rest)| {
      word.eq_ignore_ascii_case(ENGLISH) && rest.chars().next().is_none_or(|c| is_space(c) || ":(（".contains(c))
    })
}

pub fn is_closed_status(status: &str) -> bool {
  status.get(..6).is_some_and(|word| word.eq_ignore_ascii_case("closed"))
}

pub fn is_open_status(status: &str) -> bool {
  status.starts_with("open")
}

/// A digit of a number that a person writes: ASCII or full-width.
fn digit(character: char) -> Option<char> {
  match character {
    | '0'..='9' => Some(character),
    | '０'..='９' => char::from_digit(u32::from(character) - u32::from('０'), 10),
    | _ => None,
  }
}

/// The number of an issue, of any length. The order is that of the numbers.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct IssueNumber {
  length: usize,
  digits: String,
}

impl IssueNumber {
  /// The number at the start of the text.
  fn at_start(text: &str) -> Option<Self> {
    let digits: String = text.chars().map_while(digit).collect();
    if digits.is_empty() {
      return None;
    }
    let significant = digits.trim_start_matches('0');
    let digits = if significant.is_empty() { "0" } else { significant }.to_string();
    Some(Self { length: digits.len(), digits })
  }

  /// The first `#N` in the text.
  pub fn first_in(text: &str) -> Option<Self> {
    text.split('#').skip(1).find_map(Self::at_start)
  }

  /// The number of an issue field that is `#N` and nothing else.
  pub fn exactly(text: &str) -> Option<Self> {
    let class = |character: char| match character {
      | '#' => IssueChar::Hash,
      | _ if digit(character).is_some() => IssueChar::Digit,
      | _ => IssueChar::Other,
    };
    is_issue(&text.chars().map(class).collect::<Vec<_>>()).then(|| Self::first_in(text)).flatten()
  }
}

impl fmt::Display for IssueNumber {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.digits)
  }
}

/// The issues that a text refers to, as `#N` or `issues/N` without an ASCII letter, an ASCII digit
/// or `_` before it. Japanese text may stand right before it.
pub fn referenced_issues(text: &str) -> BTreeSet<IssueNumber> {
  let mut issues = BTreeSet::new();
  for mark in ["#", "issues/"] {
    for (at, _) in text.match_indices(mark) {
      let continues_word = text[..at].ends_with(|c: char| c.is_ascii_alphanumeric() || c == '_');
      if !continues_word {
        issues.extend(IssueNumber::at_start(&text[at + mark.len()..]));
      }
    }
  }
  issues
}

/// The order of the entries: by the first issue that they name, then by the name of the file. An
/// entry without an issue comes last, where `sys.maxsize` put it.
pub fn sort_key(issue: &str) -> IssueNumber {
  let last = i64::MAX.to_string();
  IssueNumber::first_in(issue).unwrap_or(IssueNumber { length: last.len(), digits: last })
}
