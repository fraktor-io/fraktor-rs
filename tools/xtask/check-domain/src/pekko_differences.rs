// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask pekko-differences`: which files `docs/pekko-differences/` may hold, which
//! entries are usable, and when a ported ledger node contradicts an open temporary difference
//! (#1827, #2164).

use alloc::{string::ToString, vec::Vec};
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

/// The code points of a text. The decisions below read them, because Lean cannot read a `str`.
pub fn code_points(text: &str) -> Vec<u32> {
  text.chars().map(u32::from).collect()
}

/// White space as `str.strip` and `\s` of Python see it.
fn is_space(point: u32) -> bool {
  matches!(
    point,
    0x09..=0x0d
      | 0x1c..=0x20
      | 0x85
      | 0xa0
      | 0x1680
      | 0x2000..=0x200a
      | 0x2028
      | 0x2029
      | 0x202f
      | 0x205f
      | 0x3000
  )
}

pub fn strip(text: &str) -> &str {
  text.trim_matches(|character| is_space(u32::from(character)))
}

/// `一時的`
const JAPANESE: [u32; 3] = [0x4e00, 0x6642, 0x7684];
/// `temporary`
const ENGLISH: [u32; 9] = [0x74, 0x65, 0x6d, 0x70, 0x6f, 0x72, 0x61, 0x72, 0x79];
/// `closed`
const CLOSED: [u32; 6] = [0x63, 0x6c, 0x6f, 0x73, 0x65, 0x64];
/// `open`
const OPEN: [u32; 4] = [0x6f, 0x70, 0x65, 0x6e];
/// `#`
const HASH: [u32; 1] = [0x23];
/// `issues/`
const ISSUES: [u32; 7] = [0x69, 0x73, 0x73, 0x75, 0x65, 0x73, 0x2f];

/// The letter in lower case, for ASCII only.
fn lower_case(point: u32) -> u32 {
  if matches!(point, 0x41..=0x5a) {
    point + 0x20
  } else {
    point
  }
}

/// Whether the word stands at this place. With `any_case`, upper case letters count as well.
fn has_word(text: &[u32], at: usize, word: &[u32], any_case: bool) -> bool {
  if at > text.len() || text.len() - at < word.len() {
    return false;
  }
  let mut offset = 0;
  while offset < word.len() {
    let point = text[at + offset];
    let point = if any_case { lower_case(point) } else { point };
    if point != word[offset] {
      return false;
    }
    offset += 1;
  }
  true
}

/// Whether the word `temporary` ends before this: white space, `:` or an opening parenthesis.
fn ends_category(point: u32) -> bool {
  is_space(point) || matches!(point, 0x3a | 0x28 | 0xff08)
}

/// Whether the category is `一時的...`, or `temporary` at the end or before white space, `:` or a
/// parenthesis, in any case.
pub fn is_temporary_category(category: &[u32]) -> bool {
  if has_word(category, 0, &JAPANESE, false) {
    return true;
  }
  has_word(category, 0, &ENGLISH, true) && (category.len() == ENGLISH.len() || ends_category(category[ENGLISH.len()]))
}

pub fn is_closed_status(status: &[u32]) -> bool {
  has_word(status, 0, &CLOSED, true)
}

pub fn is_open_status(status: &[u32]) -> bool {
  has_word(status, 0, &OPEN, false)
}

/// The value of a digit in a number that a person writes: ASCII or full-width.
fn digit(point: u32) -> Option<u32> {
  match point {
    | 0x30..=0x39 => Some(point - 0x30),
    | 0xff10..=0xff19 => Some(point - 0xff10),
    | _ => None,
  }
}

/// The number of an issue, of any length. The order is that of the numbers.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct IssueNumber {
  length: usize,
  /// The values of the digits, without zeros at the start.
  digits: Vec<u32>,
}

/// The digits from `start` on, without zeros at their start, and where they end.
fn read_digits(text: &[u32], start: usize) -> (Vec<u32>, usize) {
  let mut digits = Vec::new();
  let mut at = start;
  while at < text.len() {
    let Some(value) = digit(text[at]) else { break };
    if value != 0 || !digits.is_empty() {
      digits.push(value);
    }
    at += 1;
  }
  (digits, at)
}

/// The number that starts here, and where it ends.
fn number_at(text: &[u32], start: usize) -> Option<(IssueNumber, usize)> {
  let (mut digits, end) = read_digits(text, start);
  if end == start {
    return None;
  }
  if digits.is_empty() {
    digits.push(0);
  }
  Some((IssueNumber { length: digits.len(), digits }, end))
}

/// An ASCII letter, an ASCII digit or `_`.
fn continues_word(point: u32) -> bool {
  matches!(point, 0x30..=0x39 | 0x41..=0x5a | 0x5f | 0x61..=0x7a)
}

/// Where the number of a reference starts whose `#` or `issues/` stands at this place.
fn number_start(text: &[u32], at: usize) -> Option<usize> {
  if at > 0 && continues_word(text[at - 1]) {
    None
  } else if has_word(text, at, &HASH, false) {
    Some(at + HASH.len())
  } else if has_word(text, at, &ISSUES, false) {
    Some(at + ISSUES.len())
  } else {
    None
  }
}

/// The issues that a text refers to, as `#N` or `issues/N` without an ASCII letter, an ASCII digit
/// or `_` before it. Japanese text may stand right before it.
pub fn referenced_issues(text: &[u32]) -> Vec<IssueNumber> {
  let mut issues = Vec::new();
  let mut at = 0;
  while at < text.len() {
    if let Some(start) = number_start(text, at) {
      if let Some((number, _)) = number_at(text, start) {
        issues.push(number);
      }
    }
    at += 1;
  }
  issues
}

impl IssueNumber {
  /// The number of an issue field that is `#N` and nothing else.
  pub fn exactly(text: &[u32]) -> Option<Self> {
    if !has_word(text, 0, &HASH, false) {
      return None;
    }
    match number_at(text, HASH.len()) {
      | Some((number, end)) if end == text.len() => Some(number),
      | _ => None,
    }
  }

  /// The first `#N` in the text.
  pub fn first_in(text: &[u32]) -> Option<Self> {
    (0..text.len())
      .filter(|at| has_word(text, *at, &HASH, false))
      .find_map(|at| number_at(text, at + HASH.len()))
      .map(|(number, _)| number)
  }
}

impl fmt::Display for IssueNumber {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.digits.iter().try_for_each(|digit| write!(formatter, "{digit}"))
  }
}

/// The order of the entries: by the first issue that they name, then by the name of the file. An
/// entry without an issue comes last, where `sys.maxsize` put it.
pub fn sort_key(issue: &[u32]) -> IssueNumber {
  IssueNumber::first_in(issue).unwrap_or_else(|| {
    let digits: Vec<u32> = i64::MAX.to_string().bytes().map(|digit| u32::from(digit - b'0')).collect();
    IssueNumber { length: digits.len(), digits }
  })
}
