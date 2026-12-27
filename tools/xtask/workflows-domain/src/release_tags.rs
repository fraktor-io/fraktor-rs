// SPDX-License-Identifier: Apache-2.0
//! Which tag a release takes, which tag its notes start from, and where a commit is listed (#3295).
//!
//! `xtask release-notes` reads the tags, the parent links, and the messages from Git and leaves every decision to this
//! module: the distance of a commit, the header of a subject, and the footers that mark a breaking change.

/// A milestone (`vX.Y.Z`) or a nightly (`vX.Y.Z-nightly.<YYYYMMDD>-<HH>`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TagKind {
  Milestone,
  Nightly,
}

/// The section of the release notes that lists a commit, in the order of the sections.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReleaseCategory {
  Breaking,
  Features,
  Performance,
  BugFixes,
  Refactors,
  Other,
}

/// One tag as the released commit sees it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TagSite {
  /// `None` for a tag that names no release.
  pub kind:  Option<TagKind>,
  /// Distance of the tagged commit in parent links. `None` outside the history.
  pub depth: Option<usize>,
}

#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
fn is_digit(byte: u8) -> bool {
  byte >= b'0' && byte <= b'9'
}

/// Eight digits of `text` from `start`; the caller has checked the length.
fn is_date(text: &[u8], start: usize) -> bool {
  is_digit(text[start])
    && is_digit(text[start + 1])
    && is_digit(text[start + 2])
    && is_digit(text[start + 3])
    && is_digit(text[start + 4])
    && is_digit(text[start + 5])
    && is_digit(text[start + 6])
    && is_digit(text[start + 7])
}

/// Whether `text` starts with `nightly.`; the caller has checked the length.
fn starts_nightly(text: &[u8]) -> bool {
  text[0] == b'n'
    && text[1] == b'i'
    && text[2] == b'g'
    && text[3] == b'h'
    && text[4] == b't'
    && text[5] == b'l'
    && text[6] == b'y'
    && text[7] == b'.'
}

/// Kind of a tag `v<SemVer>` from its pre-release part and whether it has build metadata.
#[expect(clippy::len_zero, reason = "Aeneas extracts Slice::len directly without Slice::is_empty")]
pub fn kind_of_tag(prerelease: &[u8], build: bool) -> Option<TagKind> {
  if build {
    return None;
  }
  if prerelease.len() == 0 {
    return Some(TagKind::Milestone);
  }
  if prerelease.len() != 19 {
    return None;
  }
  if starts_nightly(prerelease)
    && is_date(prerelease, 8)
    && prerelease[16] == b'-'
    && is_digit(prerelease[17])
    && is_digit(prerelease[18])
  {
    return Some(TagKind::Nightly);
  }
  None
}

/// Pre-release part `nightly.<YYYYMMDD>-<HH>` for the UTC time `at` (`YYYYMMDDHH`), or `None` when
/// `at` is no such time. A scheduled run often starts late, so it takes the hour of its slot (00 or
/// 12), not of its start.
pub fn nightly_prerelease(at: &[u8], scheduled: bool) -> Option<[u8; 19]> {
  if at.len() != 10 {
    return None;
  }
  if !(is_date(at, 0) && is_digit(at[8]) && is_digit(at[9])) {
    return None;
  }
  let started = (at[8] - b'0') * 10 + (at[9] - b'0');
  if started >= 24 {
    return None;
  }
  let hour = if scheduled { started / 12 * 12 } else { started };
  Some([
    b'n',
    b'i',
    b'g',
    b'h',
    b't',
    b'l',
    b'y',
    b'.',
    at[0],
    at[1],
    at[2],
    at[3],
    at[4],
    at[5],
    at[6],
    at[7],
    b'-',
    b'0' + hour / 10,
    b'0' + hour % 10,
  ])
}

/// Whether `major.minor.patch` is `0.0.0`, which the workspace has until its first release and
/// which therefore takes no nightly tag.
pub fn is_uninitialized_version(major: u64, minor: u64, patch: u64) -> bool {
  major == 0 && minor == 0 && patch == 0
}

/// A parent of a commit. Both are positions in the history, where a commit comes before its parents.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParentLink {
  pub child:  usize,
  pub parent: usize,
}

/// Write to `depths`, which holds `None` for each commit, how few parent links lead from commit 0 to
/// each commit. `links` is in the order of its children, so the depth of a child is final when its
/// links are read.
#[expect(clippy::len_zero, reason = "Aeneas extracts Slice::len directly without Slice::is_empty")]
pub fn measure_depths(depths: &mut [Option<usize>], links: &[ParentLink]) {
  if depths.len() == 0 {
    return;
  }
  depths[0] = Some(0);
  let mut index = 0;
  while index < links.len() {
    let link = links[index];
    if link.child < depths.len() && link.parent < depths.len() {
      depths[link.parent] = shorter(depths[link.parent], depths[link.child]);
    }
    index += 1;
  }
}

/// Depth of a parent from the one known so far and from the depth of a child.
fn shorter(known: Option<usize>, child: Option<usize>) -> Option<usize> {
  match (known, child) {
    | (_, None) => known,
    | (Some(known), Some(child)) if known <= child => Some(known),
    | (_, Some(child)) => Some(child + 1),
  }
}

/// The notes of a milestone start from a milestone; those of a nightly start from either kind.
fn accepted_depth(release: TagKind, site: &TagSite) -> Option<usize> {
  match (release, site.kind) {
    | (_, None) | (TagKind::Milestone, Some(TagKind::Nightly)) => None,
    | _ => site.depth,
  }
}

fn nearer(best: Option<(usize, usize)>, index: usize, depth: Option<usize>) -> Option<(usize, usize)> {
  match (best, depth) {
    | (_, None) => best,
    | (None, Some(depth)) => Some((index, depth)),
    | (Some((_, nearest)), Some(depth)) => {
      if depth <= nearest {
        Some((index, depth))
      } else {
        best
      }
    },
  }
}

/// Index of the tag that the notes of a release start from: the accepted tag at the smallest distance,
/// and the last of several there. SemVer order would put `v0.1.0-nightly.*` before `v0.1.0`,
/// although it is cut from a later commit.
pub fn previous_tag_index(sites: &[TagSite], release: TagKind) -> Option<usize> {
  let mut best = None;
  let mut index = 0;
  while index < sites.len() {
    best = nearer(best, index, accepted_depth(release, &sites[index]));
    index += 1;
  }
  match best {
    | Some((index, _)) => Some(index),
    | None => None,
  }
}

/// Whether `text` holds `word` at `start`.
fn has_at(text: &[u8], start: usize, word: &[u8]) -> bool {
  let mut index = 0;
  while index < word.len() {
    if start + index >= text.len() || text[start + index] != word[index] {
      return false;
    }
    index += 1;
  }
  true
}

#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
fn is_upper(byte: u8) -> bool {
  byte >= b'A' && byte <= b'Z'
}

#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
fn is_letter(byte: u8) -> bool {
  is_upper(byte) || (byte >= b'a' && byte <= b'z')
}

fn lower(byte: u8) -> u8 {
  if is_upper(byte) {
    byte + 32
  } else {
    byte
  }
}

/// Whether the first `end` bytes of `subject` spell the lower-case `name` in any case.
fn is_type(subject: &[u8], end: usize, name: &[u8]) -> bool {
  if end != name.len() || end > subject.len() {
    return false;
  }
  let mut index = 0;
  while index < name.len() {
    if lower(subject[index]) != name[index] {
      return false;
    }
    index += 1;
  }
  true
}

/// Section of a commit whose type is the first `end` bytes of `subject`.
fn category_of(subject: &[u8], end: usize, breaking: bool) -> ReleaseCategory {
  if breaking {
    ReleaseCategory::Breaking
  } else if is_type(subject, end, b"feat") {
    ReleaseCategory::Features
  } else if is_type(subject, end, b"perf") {
    ReleaseCategory::Performance
  } else if is_type(subject, end, b"fix") {
    ReleaseCategory::BugFixes
  } else if is_type(subject, end, b"refactor") {
    ReleaseCategory::Refactors
  } else {
    ReleaseCategory::Other
  }
}

/// Where the parts of a subject `<type>[(<scope>)][!]: <description>` are, as byte offsets.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Header {
  /// End of the type, which starts the subject. A scope opens here.
  pub type_end:    usize,
  /// Position of the parenthesis that closes the scope.
  pub scope_end:   Option<usize>,
  /// Whether a `!` marks a breaking change.
  pub breaking:    bool,
  /// Start of the description.
  pub description: usize,
}

/// What the release notes need to know about a commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Commit {
  /// `None` for a subject that is no Conventional Commits header.
  pub header:   Option<Header>,
  pub category: ReleaseCategory,
}

/// Position after the letters that start `subject`.
fn letters_end(subject: &[u8]) -> usize {
  let mut index = 0;
  while index < subject.len() && is_letter(subject[index]) {
    index += 1;
  }
  index
}

/// Position of the first closing parenthesis from `start`, or the length of `subject`.
fn scope_close(subject: &[u8], start: usize) -> usize {
  let mut index = start;
  while index < subject.len() && subject[index] != b')' {
    index += 1;
  }
  index
}

/// Header whose type ends at `type_end` and whose scope, if any, closes just before `after`.
fn header_after(subject: &[u8], type_end: usize, scope_end: Option<usize>, after: usize) -> Option<Header> {
  let breaking = has_at(subject, after, b"!");
  let colon = if breaking { after + 1 } else { after };
  if has_at(subject, colon, b": ") && colon + 2 < subject.len() {
    Some(Header { type_end, scope_end, breaking, description: colon + 2 })
  } else {
    None
  }
}

fn header_of(subject: &[u8]) -> Option<Header> {
  let type_end = letters_end(subject);
  if type_end == 0 {
    return None;
  }
  if !has_at(subject, type_end, b"(") {
    return header_after(subject, type_end, None, type_end);
  }
  let close = scope_close(subject, type_end + 1);
  if close >= subject.len() {
    return None;
  }
  header_after(subject, type_end, Some(close), close + 1)
}

/// What a line after the subject is to the footers of a message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BodyLine {
  /// Nothing but spaces, tabs, and carriage returns.
  Blank,
  /// `BREAKING CHANGE:` or `BREAKING-CHANGE:` starts the line.
  Breaking,
  /// `<token>: ` or `<token> #` starts the line.
  Footer,
  Text,
}

fn is_blank(line: &[u8]) -> bool {
  let mut index = 0;
  while index < line.len() {
    if line[index] != b' ' && line[index] != b'\t' && line[index] != b'\r' {
      return false;
    }
    index += 1;
  }
  true
}

/// Position after the letters, digits, and hyphens that start `line`.
fn token_end(line: &[u8]) -> usize {
  let mut index = 0;
  while index < line.len() && (is_letter(line[index]) || is_digit(line[index]) || line[index] == b'-') {
    index += 1;
  }
  index
}

pub fn body_line(line: &[u8]) -> BodyLine {
  if is_blank(line) {
    return BodyLine::Blank;
  }
  if has_at(line, 0, b"BREAKING CHANGE:") || has_at(line, 0, b"BREAKING-CHANGE:") {
    return BodyLine::Breaking;
  }
  let end = token_end(line);
  if end > 0 && (has_at(line, end, b": ") || has_at(line, end, b" #")) {
    return BodyLine::Footer;
  }
  BodyLine::Text
}

/// What the lines read so far say about the last paragraph.
#[derive(Clone, Copy)]
struct Paragraph {
  /// Whether a blank line ended it.
  ended:    bool,
  /// Whether a blank line stands before it and its first line is a footer.
  footers:  bool,
  /// Whether it has footers and one of them names a breaking change.
  breaking: bool,
}

fn read_line(last: Paragraph, line: BodyLine) -> Paragraph {
  match line {
    | BodyLine::Blank => Paragraph { ended: true, footers: last.footers, breaking: last.breaking },
    | BodyLine::Breaking => {
      let footers = last.ended || last.footers;
      Paragraph { ended: false, footers, breaking: footers }
    },
    | BodyLine::Footer => {
      Paragraph { ended: false, footers: last.ended || last.footers, breaking: last.breaking && !last.ended }
    },
    | BodyLine::Text => {
      Paragraph { ended: false, footers: last.footers && !last.ended, breaking: last.breaking && !last.ended }
    },
  }
}

/// Whether the footers after the subject name a breaking change. The footers are the last paragraph,
/// when a blank line stands before it and its first line is a footer.
fn has_breaking_footer(body: &[BodyLine]) -> bool {
  let mut last = Paragraph { ended: false, footers: false, breaking: false };
  let mut index = 0;
  while index < body.len() {
    last = read_line(last, body[index]);
    index += 1;
  }
  last.breaking
}

/// Header and section of a commit from its subject and from the lines after it. A breaking change is
/// marked by a `!` in the header or by a footer, which counts without a header too.
pub fn classify_commit(subject: &[u8], body: &[BodyLine]) -> Commit {
  let footer = has_breaking_footer(body);
  match header_of(subject) {
    | Some(header) => {
      Commit { header: Some(header), category: category_of(subject, header.type_end, header.breaking || footer) }
    },
    | None => {
      Commit { header: None, category: if footer { ReleaseCategory::Breaking } else { ReleaseCategory::Other } }
    },
  }
}
