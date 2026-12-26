// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask qnt-coverage --pekko-specs`: which places in Pekko's `*Spec.scala` a `.qnt`
//! spec cites, which `*Spec` a citation means, and which test cases its lines reach (#3006).

use alloc::{borrow::ToOwned, string::String, vec::Vec};

const FILE_END: &str = "Spec.scala";

/// Lines of a file, both ends included.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct LineRange {
  pub first: u32,
  pub last:  u32,
}

impl LineRange {
  pub fn overlaps(self, other: Self) -> bool {
    self.first <= other.last && other.first <= self.last
  }
}

/// A `*Spec.scala` that a comment names, with the lines it gives. No lines means the file alone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Citation {
  pub path:  String,
  pub lines: Vec<LineRange>,
}

/// Which comments of a spec count as citations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CitationForm {
  /// Any comment that names a `*Spec.scala`, for a spec from before `spec-version: 0.2.0`.
  AnyComment,
  /// Only `// Pekko <commit> <path>:<line>` and `// spec: <path>:<line>`, for `0.2.x`.
  Provenance,
}

/// The citations in the comments of a `.qnt` file, in the order of the text.
pub fn citations(text: &str, form: CitationForm) -> Vec<Citation> {
  let mut found = Vec::new();
  let mut in_block = false;
  for line in text.lines() {
    match form {
      | CitationForm::AnyComment => {
        for comment in comments(line, &mut in_block) {
          read_citations(comment, &mut found);
        }
      },
      | CitationForm::Provenance => {
        if let Some(places) = line.trim().strip_prefix("// ").and_then(provenance) {
          read_citations(places, &mut found);
        }
      },
    }
  }
  found
}

/// What a provenance line cites, after its `Pekko <commit>` or `spec:`.
fn provenance(comment: &str) -> Option<&str> {
  if let Some(places) = comment.strip_prefix("spec:") {
    return Some(places);
  }
  let (commit, place) = comment.strip_prefix("Pekko ")?.split_once(' ')?;
  (commit.len() == 40 && commit.bytes().all(|byte| byte.is_ascii_hexdigit())).then_some(place)
}

/// The parts of a line inside `//` or `/* */`. A slash inside a string opens no comment.
fn comments<'a>(line: &'a str, in_block: &mut bool) -> Vec<&'a str> {
  let mut found = Vec::new();
  let mut rest = line;
  loop {
    if *in_block {
      let Some((inside, after)) = rest.split_once("*/") else {
        found.push(rest);
        return found;
      };
      found.push(inside);
      *in_block = false;
      rest = after;
    }
    let mut in_string = false;
    let opening = rest.char_indices().find(|(at, character)| {
      in_string ^= *character == '"';
      !in_string && (rest[*at..].starts_with("//") || rest[*at..].starts_with("/*"))
    });
    let Some((at, _)) = opening else { return found };
    let after = &rest[at + 2..];
    if rest[at..].starts_with("//") {
      found.push(after);
      return found;
    }
    *in_block = true;
    rest = after;
  }
}

fn read_citations(comment: &str, found: &mut Vec<Citation>) {
  let is_path = |character: char| character.is_ascii_alphanumeric() || matches!(character, '/' | '.' | '_' | '-');
  let mut rest = comment;
  while let Some(at) = rest.find(FILE_END) {
    let (before, after) = rest.split_at(at + FILE_END.len());
    let path = before.rsplit(|character| !is_path(character)).next().unwrap_or(before);
    rest = after;
    let goes_on = after.starts_with(|next: char| next.is_ascii_alphanumeric() || next == '_');
    let has_name = path.rsplit('/').next().is_some_and(|name| name.len() > FILE_END.len());
    if has_name && !goes_on {
      found.push(Citation { path: path.to_owned(), lines: line_ranges(after) });
    }
  }
}

/// The lines after a path: `:12`, `:12-15`, and more of them after a comma or `and`.
fn line_ranges(text: &str) -> Vec<LineRange> {
  let mut ranges = Vec::new();
  let mut next = text.strip_prefix(':').and_then(line_range);
  while let Some((range, rest)) = next {
    // A reversed range names no line.
    ranges.extend((0 < range.first && range.first <= range.last).then_some(range));
    next = next_range(rest);
  }
  ranges
}

/// `, 3 cases` and `and 2 more` go on in prose. A number behind a blank is a line only as `:12` or
/// `12-15`.
fn next_range(text: &str) -> Option<(LineRange, &str)> {
  let separator = [", and ", ", ", ",", " and "].into_iter().find(|separator| text.starts_with(separator))?;
  let after = &text[separator.len()..];
  let places = after.strip_prefix(':').unwrap_or(after);
  let (range, rest) = line_range(places)?;
  let number = &places[..places.len() - rest.len()];
  (separator == "," || places.len() < after.len() || number.contains('-')).then_some((range, rest))
}

fn line_range(text: &str) -> Option<(LineRange, &str)> {
  let (first, rest) = number(text)?;
  let (last, rest) = rest.strip_prefix('-').and_then(number).unwrap_or((first, rest));
  Some((LineRange { first, last }, rest))
}

fn number(text: &str) -> Option<(u32, &str)> {
  let end = text.find(|character: char| !character.is_ascii_digit()).unwrap_or(text.len());
  Some((text[..end].parse().ok()?, &text[end..]))
}

/// What a cited path means among the known paths.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Resolution {
  /// The index of the known path.
  Known(usize),
  /// Several known files fit a short path equally well.
  Ambiguous,
  Unknown,
}

/// Finds the known path that `cited` means. `beside` holds every path the same `.qnt` cites.
///
/// A path with `/src/` is complete and has to be a known one. A shorter one, as `AskSpec.scala` or
/// `typed/AskSpec.scala`, means the file of that name that shares the most directories in front of
/// the name. When several share as many, it means the one that a complete path in `beside` names.
pub fn resolve(cited: &str, beside: &[&str], known: &[&str]) -> Resolution {
  if cited.contains("/src/") {
    return known.iter().position(|path| ends_with_path(cited, path)).map_or(Resolution::Unknown, Resolution::Known);
  }
  let shared = |path: &str| path.rsplit('/').zip(cited.rsplit('/')).take_while(|(left, right)| left == right).count();
  let most = known.iter().map(|path| shared(path)).max().unwrap_or(0);
  if most == 0 {
    return Resolution::Unknown;
  }
  let fitting: Vec<usize> = (0..known.len()).filter(|at| shared(known[*at]) == most).collect();
  let is_beside = |at: &usize| beside.iter().any(|path| ends_with_path(path, known[*at]));
  let named: Vec<usize> = fitting.iter().copied().filter(is_beside).collect();
  match (fitting.as_slice(), named.as_slice()) {
    | ([only], _) | (_, [only]) => Resolution::Known(*only),
    | _ => Resolution::Ambiguous,
  }
}

/// Whether `text` is `path`, or `path` behind a directory such as the one of a checkout.
fn ends_with_path(text: &str, path: &str) -> bool {
  text.strip_suffix(path).is_some_and(|before| before.is_empty() || before.ends_with('/'))
}

/// What one line of a Scala file does to the blocks around it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScalaLine {
  /// The `}` that the line begins with.
  pub closes_first: usize,
  /// The name of the test case that the line opens.
  pub case:         Option<String>,
  /// The `{` minus the `}` on the rest of the line.
  pub depth_change: i64,
}

/// A test case with its lines, from its name to its closing brace.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TestCase {
  pub name:  String,
  pub lines: LineRange,
}

/// The test cases of a file, in the order of the text. One that never closes ends with the file.
pub fn test_cases(lines: &[ScalaLine]) -> Vec<TestCase> {
  let mut cases: Vec<TestCase> = Vec::new();
  let mut open: Vec<(usize, i64)> = Vec::new();
  let mut depth = 0;
  for (number, line) in (1..).zip(lines) {
    // A case is closed on the line of its brace, so that line still belongs to it.
    let closed = depth - i64::try_from(line.closes_first).unwrap_or(i64::MAX);
    for (case, _) in &open {
      cases[*case].lines.last = number;
    }
    open.retain(|(_, outside)| closed > *outside);
    if let Some(name) = &line.case {
      open.push((cases.len(), closed));
      cases.push(TestCase { name: name.clone(), lines: LineRange { first: number, last: number } });
    }
    depth = closed.saturating_add(line.depth_change);
    open.retain(|(_, outside)| depth > *outside);
  }
  cases
}
