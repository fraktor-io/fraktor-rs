// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask qnt-coverage --pekko-specs`: which places in Pekko's `*Spec.scala` a `.qnt`
//! spec cites, which `*Spec` a citation means, and which test cases its lines reach (#3006).

use alloc::{borrow::ToOwned, string::String, vec::Vec};

use crate::pekko_spec_decisions::{closing_line, pick, Braces, Fit, LineRange, Resolution};

const FILE_END: &str = "Spec.scala";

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
  match form {
    | CitationForm::AnyComment => {
      for comment in joined_comments(text) {
        read_citations(&comment, &mut found);
      }
    },
    // `qnt-spec-lint` wants every place of such a line on that line, so it never goes on.
    | CitationForm::Provenance => {
      for places in text.lines().filter_map(|line| line.trim().strip_prefix("// ").and_then(provenance)) {
        read_citations(places, &mut found);
      }
    },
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

/// The comments of a text. A comment that fills the start of a line goes on with the one that the
/// line before ends in, so a line break in a list of ranges reads as a blank. An empty comment line
/// ends a comment.
fn joined_comments(text: &str) -> Vec<String> {
  let mut joined: Vec<String> = Vec::new();
  let mut inside = Inside::Code;
  let mut goes_on = false;
  for line in text.lines() {
    let begins_in_comment = inside == Inside::Block || line.trim_start().starts_with("//");
    let found = comments(line, &mut inside);
    for (at, comment) in found.iter().enumerate() {
      let words = comment.trim_start_matches(|mark: char| mark.is_whitespace() || matches!(mark, '/' | '*'));
      match joined.last_mut() {
        | Some(before) if at == 0 && goes_on && begins_in_comment && !words.is_empty() => {
          before.truncate(before.trim_end().len());
          before.push(' ');
          before.push_str(words);
        },
        | _ => joined.push((*comment).to_owned()),
      }
    }
    goes_on = found.last().is_some_and(|comment| line.ends_with(comment));
  }
  joined
}

/// Where a line of a `.qnt` file begins. A string and a block comment can go on over lines.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Inside {
  Code,
  String,
  Block,
}

/// The parts of a line inside `//` or `/* */`. A slash inside a string opens no comment. Quint has
/// no escapes, so a string always ends at the next `"`, also behind a backslash.
fn comments<'a>(line: &'a str, inside: &mut Inside) -> Vec<&'a str> {
  let mut found = Vec::new();
  let mut rest = line;
  loop {
    match inside {
      | Inside::String => {
        let Some((_, after)) = rest.split_once('"') else { return found };
        rest = after;
        *inside = Inside::Code;
      },
      | Inside::Block => {
        let Some((comment, after)) = rest.split_once("*/") else {
          found.push(rest);
          return found;
        };
        found.push(comment);
        rest = after;
        *inside = Inside::Code;
      },
      | Inside::Code => {
        let Some(at) = ["\"", "//", "/*"].iter().filter_map(|opening| rest.find(opening)).min() else { return found };
        let opened = &rest[at..];
        if let Some(comment) = opened.strip_prefix("//") {
          found.push(comment);
          return found;
        }
        (rest, *inside) =
          opened.strip_prefix("/*").map_or((&opened[1..], Inside::String), |comment| (comment, Inside::Block));
      },
    }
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

/// Finds the known path that `cited` means. `beside` holds every path the same `.qnt` cites.
///
/// A path with `/src/` is complete and has to be a known one. A shorter one, as `AskSpec.scala` or
/// `typed/AskSpec.scala`, means the file of that name that shares the most directories in front of
/// the name. When several share as many, it means the one that a complete path in `beside` names.
pub fn resolve(cited: &str, beside: &[&str], known: &[&str]) -> Resolution {
  let shared = |path: &str| path.rsplit('/').zip(cited.rsplit('/')).take_while(|(left, right)| left == right).count();
  let fit = |path: &&str| Fit {
    whole:  ends_with_path(cited, path),
    shared: shared(path),
    beside: beside.iter().any(|cited| ends_with_path(cited, path)),
  };
  pick(cited.contains("/src/"), &known.iter().map(fit).collect::<Vec<Fit>>())
}

/// Whether `text` is `path`, or `path` behind a directory such as the one of a checkout.
fn ends_with_path(text: &str, path: &str) -> bool {
  text.strip_suffix(path).is_some_and(|before| before.is_empty() || before.ends_with('/'))
}

/// One line of a Scala file.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScalaLine {
  pub braces: Braces,
  /// The name of the test case that the line opens.
  pub case:   Option<String>,
}

/// A test case with its lines, from its name to its closing brace.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TestCase {
  pub name:  String,
  pub lines: LineRange,
}

/// The test cases of a file, in the order of the text. One that never closes ends with the file.
pub fn test_cases(lines: &[ScalaLine]) -> Vec<TestCase> {
  let braces: Vec<Braces> = lines.iter().map(|line| line.braces).collect();
  let number = |at: usize| u32::try_from(at + 1).unwrap_or(u32::MAX);
  let case = |(at, line): (usize, &ScalaLine)| {
    let range = LineRange { first: number(at), last: number(closing_line(&braces, at)) };
    line.case.clone().map(|name| TestCase { name, lines: range })
  };
  lines.iter().enumerate().filter_map(case).collect()
}
