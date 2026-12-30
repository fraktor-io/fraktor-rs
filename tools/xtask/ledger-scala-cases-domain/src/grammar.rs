// SPDX-License-Identifier: Apache-2.0
//! The line shapes of the ScalaTest grammar the ledger reads: headings, cases, bindings, and
//! the fragments that mark a declaration the parser does not read.

use alloc::{string::String, vec::Vec};

use crate::{
  bound::Budget,
  chars::{is_ident_start, is_space, is_word},
  decision::counted_wrapper,
  keywords::HEADING_KEYWORDS,
};

fn skip_space(b: &Budget, s: &[char], mut i: usize) -> usize {
  while b.get(s, i).is_some_and(|c| is_space(*c)) {
    i += 1;
  }
  i
}

fn starts(b: &Budget, s: &[char], i: usize, lit: &str) -> bool {
  lit.chars().enumerate().all(|(k, c)| b.get(s, i + k) == Some(&c))
}

/// A `\b` right after a word: the next character is not a word character.
fn word_ends(b: &Budget, s: &[char], i: usize) -> bool {
  !b.get(s, i).is_some_and(|c| is_word(*c))
}

/// A `\b` right before a word: the previous character is not a word character.
fn word_starts(b: &Budget, s: &[char], i: usize) -> bool {
  i == 0 || !b.get(s, i - 1).is_some_and(|c| is_word(*c))
}

const MODIFIERS: [&str; 5] = ["override", "protected", "private", "final", "lazy"];

fn text(s: &[char]) -> String {
  s.iter().collect()
}

/// `(must|should|when|can)\s*\{` at `i`: the index after the brace.
pub(crate) fn heading_block(b: &Budget, s: &[char], i: usize) -> Option<usize> {
  let word = HEADING_KEYWORDS.iter().find(|kw| starts(b, s, i, kw))?;
  let brace = skip_space(b, s, i + word.len());
  (b.get(s, brace) == Some(&'{')).then_some(brace + 1)
}

/// `word\b` at `i`: the index after the word.
fn whole_word(b: &Budget, s: &[char], i: usize, word: &str) -> Option<usize> {
  (starts(b, s, i, word) && word_ends(b, s, i + word.len())).then_some(i + word.len())
}

/// One heading term at `i`, a string literal or a dotted identifier: the index after it.
fn heading_term(b: &Budget, s: &[char], i: usize) -> Option<usize> {
  match *b.get(s, i)? {
    | '"' => (i + 1..s.len()).find(|&k| b.get(s, k) == Some(&'"')).map(|k| k + 1),
    | c if is_ident_start(c) => {
      let mut j = i + 1;
      loop {
        while b.get(s, j).is_some_and(|c| is_word(*c)) {
          j += 1;
        }
        if b.get(s, j) == Some(&'.') && b.get(s, j + 1).is_some_and(|c| is_ident_start(*c)) {
          j += 2;
        } else {
          return Some(j);
        }
      }
    },
    | _ => None,
  }
}

/// Terms joined by `+` from `i`: the span of each term.
fn heading_terms(b: &Budget, s: &[char], i: usize) -> Option<Vec<(usize, usize)>> {
  let mut terms = Vec::from([(i, heading_term(b, s, i)?)]);
  loop {
    let plus = skip_space(b, s, terms[terms.len() - 1].1);
    if b.get(s, plus) != Some(&'+') {
      return Some(terms);
    }
    let start = skip_space(b, s, plus + 1);
    let Some(end) = heading_term(b, s, start) else {
      return Some(terms);
    };
    terms.push((start, end));
  }
}

/// A `"text" must {` or `"a" + name should {` heading line.
pub(crate) struct Heading {
  /// The source of each term.
  pub(crate) terms:   Vec<String>,
  pub(crate) keyword: &'static str,
  /// The index after the opening brace.
  pub(crate) end:     usize,
}

pub(crate) fn heading(b: &Budget, work: &[char]) -> Option<Heading> {
  let terms = heading_terms(b, work, skip_space(b, work, 0))?;
  let after = terms[terms.len() - 1].1;
  let kw_at = skip_space(b, work, after);
  if kw_at == after {
    return None;
  }
  let keyword = ["must", "should"].into_iter().find(|kw| starts(b, work, kw_at, kw))?;
  let brace = skip_space(b, work, kw_at + keyword.len());
  (b.get(work, brace) == Some(&'{')).then(|| Heading {
    terms: terms.iter().map(|(a, b)| text(&work[*a..*b])).collect(),
    keyword,
    end: brace + 1,
  })
}

/// `it\s+should\s+` at `i`: the index after it.
fn it_should(b: &Budget, s: &[char], i: usize) -> Option<usize> {
  if !starts(b, s, i, "it") {
    return None;
  }
  let should = skip_space(b, s, i + 2);
  if should == i + 2 || !starts(b, s, should, "should") {
    return None;
  }
  let after = skip_space(b, s, should + 6);
  (after > should + 6).then_some(after)
}

/// `it\s+should\s+"` at the start of the line.
pub(crate) fn it_should_quote(b: &Budget, work: &[char]) -> bool {
  it_should(b, work, 0).is_some_and(|i| b.get(work, i) == Some(&'"'))
}

/// A `"name" [taggedAs ...] in [within(b, ...) | assertAllStagesStopped] {` case line: the name and
/// the index after the brace.
pub(crate) fn case(b: &Budget, work: &[char]) -> Option<(String, usize)> {
  let open = skip_space(b, work, 0);
  let open = it_should(b, work, open).unwrap_or(open);
  if b.get(work, open) != Some(&'"') {
    return None;
  }
  let close = (open + 1..work.len()).find(|&k| b.get(work, k) == Some(&'"'))?;
  let name = text(&work[open + 1..close]);
  if let Some(tag) =
    whole_word(b, work, skip_space(b, work, close + 1), "taggedAs").filter(|_| is_space_at(b, work, close + 1))
  {
    let mut k = tag;
    loop {
      // Inside a run of spaces `case_body` finds what it found at the run's start.
      let inside_spaces = k > tag && is_space_at(b, work, k - 1) && is_space_at(b, work, k);
      if let Some(end) = if inside_spaces { None } else { case_body(b, work, k) } {
        return Some((name, end));
      }
      if b.get(work, k).is_none_or(|c| *c == '{') {
        break;
      }
      k += 1;
    }
  }
  case_body(b, work, close + 1).map(|end| (name, end))
}

fn is_space_at(b: &Budget, s: &[char], i: usize) -> bool {
  b.get(s, i).is_some_and(|c| is_space(*c))
}

/// `\s+in(\s+(within(b, ...)|assertAllStagesStopped))?\s*\{` at `i`: the index after the brace.
fn case_body(b: &Budget, s: &[char], i: usize) -> Option<usize> {
  let kw = skip_space(b, s, i);
  if kw == i || !starts(b, s, kw, "in") {
    return None;
  }
  let after = skip_space(b, s, kw + 2);
  if b.get(s, after) == Some(&'{') {
    return Some(after + 1);
  }
  if after == kw + 2 {
    return None;
  }
  let brace = skip_space(b, s, within(b, s, after).or_else(|| wrapper(b, s, after))?);
  (b.get(s, brace) == Some(&'{')).then_some(brace + 1)
}

/// The word at `i`, when it is a wrapper the reader counts: the index after it.
fn wrapper(b: &Budget, s: &[char], i: usize) -> Option<usize> {
  let mut end = i;
  while b.get(s, end).is_some_and(|c| is_word(*c)) {
    end += 1;
  }
  let word = s[i..end].iter().map(|c| u8::try_from(*c)).collect::<Result<Vec<u8>, _>>().ok()?;
  counted_wrapper(&word).then_some(end)
}

/// `within\((?:[^(){}]|\([^(){}]*\))*\)` at `w`: the index after the closing parenthesis.
fn within(b: &Budget, s: &[char], w: usize) -> Option<usize> {
  if !starts(b, s, w, "within(") {
    return None;
  }
  let plain = |c: &char| !matches!(c, '(' | ')' | '{' | '}');
  let mut j = w + 7;
  loop {
    match b.get(s, j) {
      | Some(c) if plain(c) => j += 1,
      | Some('(') => {
        let mut k = j + 1;
        while b.get(s, k).is_some_and(plain) {
          k += 1;
        }
        if b.get(s, k) != Some(&')') {
          break;
        }
        j = k + 1;
      },
      | _ => break,
    }
  }
  (b.get(s, j) == Some(&')')).then_some(j + 1)
}

/// `((override|protected|private|final|lazy)\s+)*` from the start: the index after them.
fn modifiers(b: &Budget, s: &[char]) -> usize {
  let mut i = 0;
  while let Some(after) = MODIFIERS.iter().find_map(|m| {
    let end = i + m.len();
    (starts(b, s, i, m) && is_space_at(b, s, end)).then(|| skip_space(b, s, end))
  }) {
    i = after;
  }
  i
}

/// `(keywords)\s+([A-Za-z_]\w*)` after the modifiers: the name's span.
fn bound_name(b: &Budget, s: &[char], keywords: &[&str]) -> Option<(usize, usize)> {
  let at = modifiers(b, s);
  let kw = keywords.iter().find(|kw| starts(b, s, at, kw))?;
  let start = skip_space(b, s, at + kw.len());
  if start == at + kw.len() || !b.get(s, start).is_some_and(|c| is_ident_start(*c)) {
    return None;
  }
  let mut end = start + 1;
  while b.get(s, end).is_some_and(|c| is_word(*c)) {
    end += 1;
  }
  Some((start, end))
}

/// The name of a `val`, `var` or `def` declaration and, for a `val` or `def` bound to one
/// string literal (and not on a line where a triple-quoted string opened), its value.
pub(crate) fn binding(b: &Budget, work: &[char], has_triple: bool) -> Option<(String, Option<String>)> {
  if !has_triple {
    if let Some(bound) = string_binding(b, work) {
      return Some(bound);
    }
  }
  bound_name(b, work, &["val", "var", "def"]).map(|(a, b)| (text(&work[a..b]), None))
}

fn string_binding(b: &Budget, work: &[char]) -> Option<(String, Option<String>)> {
  let (start, end) = bound_name(b, work, &["val", "def"])?;
  let typed = {
    let colon = skip_space(b, work, end);
    let ty = skip_space(b, work, colon + 1);
    (b.get(work, colon) == Some(&':') && starts(b, work, ty, "String")).then_some(ty + 6)
  };
  let value = typed.and_then(|t| literal_value(b, work, t)).or_else(|| literal_value(b, work, end))?;
  Some((text(&work[start..end]), Some(value)))
}

/// `\s*=\s*"([^"]*)"\s*$` at `i`.
fn literal_value(b: &Budget, s: &[char], i: usize) -> Option<String> {
  let eq = skip_space(b, s, i);
  let open = skip_space(b, s, eq + 1);
  if b.get(s, eq) != Some(&'=') || b.get(s, open) != Some(&'"') {
    return None;
  }
  let close = (open + 1..s.len()).find(|&k| b.get(s, k) == Some(&'"'))?;
  (skip_space(b, s, close + 1) == s.len()).then(|| text(&s[open + 1..close]))
}

/// `\b(in|ignore|must|should)\s*\{` anywhere: a declaration keyword left over on the line. A
/// position is tested by its first letter, then its keyword, and only then for the brace after
/// spaces, so a run of spaces is not skipped again at each of its positions.
pub(crate) fn residual_declaration(b: &Budget, s: &[char]) -> bool {
  (0..s.len()).any(|i| {
    b.get(s, i).is_some_and(|c| matches!(c, 'i' | 'm' | 's'))
      && word_starts(b, s, i)
      && ["in", "ignore", "must", "should"]
        .iter()
        .any(|kw| starts(b, s, i, kw) && b.get(s, skip_space(b, s, i + kw.len())) == Some(&'{'))
  })
}

/// A line that can open a declaration: `[it should ][ident]"` or `[.]taggedAs\b`.
pub(crate) fn declaration_subject(b: &Budget, rest: &[char]) -> bool {
  let quoted_from = |i: usize| {
    let mut j = i;
    if b.get(rest, j).is_some_and(|c| is_ident_start(*c)) {
      j += 1;
      while b.get(rest, j).is_some_and(|c| is_word(*c) || *c == '$') {
        j += 1;
      }
    }
    b.get(rest, j) == Some(&'"')
  };
  let tagged_from = |i: usize| whole_word(b, rest, i, "taggedAs").is_some();
  it_should(b, rest, 0).is_some_and(quoted_from)
    || quoted_from(0)
    || (b.get(rest, 0) == Some(&'.') && tagged_from(skip_space(b, rest, 1)))
    || tagged_from(0)
}

/// A line that continues a declaration from the line before: `[.]taggedAs`, `in` or `ignore`
/// followed by a space, brace, parenthesis or the end, or a heading keyword with its brace.
pub(crate) fn continuation_declaration(b: &Budget, rest: &[char]) -> bool {
  let at = |i: usize| {
    let in_or_ignore = ["in", "ignore"].iter().any(|kw| {
      starts(b, rest, i, kw) && b.get(rest, i + kw.len()).is_none_or(|c| is_space(*c) || matches!(c, '{' | '('))
    });
    whole_word(b, rest, i, "taggedAs").is_some() || in_or_ignore || heading_block(b, rest, i).is_some()
  };
  (b.get(rest, 0) == Some(&'.') && at(skip_space(b, rest, 1))) || at(0)
}

/// `\b(must|should|when|can)$`: the line ends in a heading keyword.
pub(crate) fn ends_with_heading_keyword(b: &Budget, rest: &[char]) -> bool {
  HEADING_KEYWORDS.iter().any(|kw| {
    let n = kw.chars().count();
    rest.len() >= n && starts(b, rest, rest.len() - n, kw) && word_starts(b, rest, rest.len() - n)
  })
}

/// `^\s*TERM(\s*\+\s*TERM)*\s+(must|should|when|can)$`: a heading whose brace is on a later
/// line.
pub(crate) fn heading_keyword_line(b: &Budget, rest: &[char]) -> bool {
  let Some(terms) = heading_terms(b, rest, skip_space(b, rest, 0)) else {
    return false;
  };
  let after = terms[terms.len() - 1].1;
  let kw_at = skip_space(b, rest, after);
  kw_at > after && HEADING_KEYWORDS.iter().any(|kw| starts(b, rest, kw_at, kw) && kw_at + kw.len() == rest.len())
}
