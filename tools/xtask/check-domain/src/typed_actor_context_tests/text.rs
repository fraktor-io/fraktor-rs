// SPDX-License-Identifier: Apache-2.0
//! Rust source as characters: comments and literals blanked out, brackets matched, words found.

use alloc::{string::String, vec::Vec};

/// An outer attribute is `#[..]`, and an inner one is `#![..]`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AttributeForm {
  Outer,
  Inner,
  Either,
}

/// A function that is declared with `fn <name>(` or `fn <name><`.
pub(crate) struct FnHead {
  pub(crate) name:  String,
  pub(crate) start: usize,
  /// After the opening `(` or `<`.
  pub(crate) end:   usize,
}

pub(crate) fn is_word(c: char) -> bool {
  c.is_alphanumeric() || c == '_'
}

pub(crate) fn is_space(c: char) -> bool {
  c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

pub(crate) fn starts(text: &[char], at: usize, prefix: &str) -> bool {
  text.get(at..).is_some_and(|rest| {
    let mut rest = rest.iter();
    prefix.chars().all(|c| rest.next() == Some(&c))
  })
}

pub(crate) fn skip_space(text: &[char], mut at: usize) -> usize {
  while at < text.len() && is_space(text[at]) {
    at += 1;
  }
  at
}

/// The place after one or more spaces.
pub(crate) fn some_space(text: &[char], at: usize) -> Option<usize> {
  let end = skip_space(text, at);
  (end > at).then_some(end)
}

pub(crate) fn find(text: &[char], from: usize, wanted: char) -> Option<usize> {
  (from..text.len()).find(|&at| text[at] == wanted)
}

pub(crate) fn trim(text: &[char]) -> &[char] {
  let start = skip_space(text, 0);
  let end = text.iter().rposition(|&c| !is_space(c)).map_or(start, |last| last + 1);
  &text[start..end]
}

/// Whether a word may start at `at`.
pub(crate) fn is_word_start(text: &[char], at: usize) -> bool {
  text.get(at).is_some_and(|&c| is_word(c)) && (at == 0 || !is_word(text[at - 1]))
}

pub(crate) fn word_end(text: &[char], mut at: usize) -> usize {
  while at < text.len() && is_word(text[at]) {
    at += 1;
  }
  at
}

/// The end of the whole word `word` at `at`. What is before `at` does not matter.
pub(crate) fn word_at(text: &[char], at: usize, word: &str) -> Option<usize> {
  let end = word_end(text, at);
  (starts(text, at, word) && end - at == word.chars().count()).then_some(end)
}

/// The end of the identifier at `at`.
pub(crate) fn ident_at(text: &[char], at: usize) -> Option<usize> {
  text.get(at).filter(|c| c.is_ascii_alphabetic() || **c == '_').map(|_| word_end(text, at))
}

pub(crate) fn string(text: &[char]) -> String {
  text.iter().collect()
}

/// The places where a word starts.
pub(crate) fn word_starts(text: &[char], from: usize) -> impl Iterator<Item = usize> + '_ {
  (from..text.len()).filter(|&at| is_word_start(text, at))
}

pub(crate) fn has_word(text: &[char], word: &str) -> bool {
  word_starts(text, 0).any(|at| word_at(text, at, word).is_some())
}

/// The end of `::<` or `(` after spaces: what follows a function that is called.
pub(crate) fn call_at(text: &[char], at: usize) -> Option<usize> {
  let at = skip_space(text, at);
  if starts(text, at, "::<") {
    Some(at + 3)
  } else {
    starts(text, at, "(").then_some(at + 1)
  }
}

/// The next `fn <name>(` or `fn <name><`.
pub(crate) fn next_fn(text: &[char], from: usize) -> Option<FnHead> {
  word_starts(text, from).find_map(|start| {
    let name = some_space(text, word_at(text, start, "fn")?)?;
    let name_end = ident_at(text, name)?;
    let open = skip_space(text, name_end);
    matches!(text.get(open), Some('(' | '<')).then(|| FnHead {
      name: string(&text[name..name_end]),
      start,
      end: open + 1,
    })
  })
}

/// The bracket that closes the one at `open`, or the last place of the text.
pub(crate) fn matching(text: &[char], open: usize) -> usize {
  let (opening, closing) = match text[open] {
    | '(' => ('(', ')'),
    | '[' => ('[', ']'),
    | _ => ('{', '}'),
  };
  closing_place(text, open, opening, closing).unwrap_or(text.len() - 1)
}

pub(crate) fn matching_paren(text: &[char], open: usize) -> Option<usize> {
  closing_place(text, open, '(', ')')
}

fn closing_place(text: &[char], open: usize, opening: char, closing: char) -> Option<usize> {
  let mut depth = 0_i64;
  (open..text.len()).find(|&at| {
    if text[at] == opening {
      depth += 1;
    } else if text[at] == closing {
      depth -= 1;
      return depth == 0;
    }
    false
  })
}

/// The comma-separated items of `text`, without those in brackets.
pub(crate) fn items(text: &[char]) -> Vec<&[char]> {
  let (mut items, mut start, mut depth) = (Vec::new(), 0, 0_i64);
  for (at, c) in text.iter().enumerate() {
    match c {
      | '(' | '[' | '{' => depth += 1,
      | ')' | ']' | '}' => depth -= 1,
      | ',' if depth == 0 => {
        items.push(&text[start..at]);
        start = at + 1;
      },
      | _ => (),
    }
  }
  items.push(&text[start..]);
  items
}

/// The stretches of a Rust block that are in no inner braces, as start and end.
pub(crate) fn top_level_items(body: &[char]) -> Vec<(usize, usize)> {
  let (mut segments, mut depth, mut start) = (Vec::new(), 0_usize, 0);
  for (at, c) in body.iter().enumerate() {
    match c {
      | '{' => {
        if depth == 0 {
          segments.push((start, at));
        }
        depth += 1;
      },
      | '}' => {
        depth = depth.saturating_sub(1);
        if depth == 0 {
          start = at + 1;
        }
      },
      | _ => (),
    }
  }
  if depth == 0 && start < body.len() {
    segments.push((start, body.len()));
  }
  segments
}

/// The place of the `[` of an attribute whose `#` is at `at`.
pub(crate) fn attribute_bracket(text: &[char], at: usize, form: AttributeForm) -> Option<usize> {
  if !starts(text, at, "#") {
    return None;
  }
  let mut next = skip_space(text, at + 1);
  let is_inner = starts(text, next, "!");
  if is_inner && form == AttributeForm::Outer || !is_inner && form == AttributeForm::Inner {
    return None;
  }
  if is_inner {
    next = skip_space(text, next + 1);
  }
  starts(text, next, "[").then_some(next)
}

fn matching_open_bracket(text: &[char], close: usize) -> Option<usize> {
  let mut depth = 0_i64;
  (0..=close).rev().find(|&at| {
    match text[at] {
      | ']' => depth += 1,
      | '[' => {
        depth -= 1;
        return depth == 0;
      },
      | _ => (),
    }
    false
  })
}

/// Where the outer attributes directly before `at` start.
pub(crate) fn attributes_start(masked: &[char], at: usize) -> usize {
  let last = |end: usize| (0..end).rev().find(|&place| !is_space(masked[place]));
  let mut start = at;
  while let Some(close) = last(start).filter(|&close| masked[close] == ']') {
    let Some(open) = matching_open_bracket(masked, close) else { break };
    let Some(hash) = last(open).filter(|&hash| masked[hash] == '#') else { break };
    start = hash;
  }
  start
}

pub(crate) fn blank(text: &mut [char], start: usize, end: usize) {
  text[start..end].iter_mut().filter(|c| **c != '\n').for_each(|c| *c = ' ');
}

fn block_comment_end(text: &[char], start: usize) -> usize {
  let (mut depth, mut at) = (0_usize, start);
  while at < text.len() {
    if starts(text, at, "/*") {
      depth += 1;
      at += 2;
    } else if starts(text, at, "*/") {
      depth -= 1;
      at += 2;
      if depth == 0 {
        return at;
      }
    } else {
      at += 1;
    }
  }
  text.len()
}

fn raw_string_end(text: &[char], start: usize) -> Option<usize> {
  if start > 0 && is_word(text[start - 1]) {
    return None;
  }
  let r = if matches!(text[start], 'b' | 'c') { start + 1 } else { start };
  if !starts(text, r, "r") {
    return None;
  }
  let hashes = text[r + 1..].iter().take_while(|c| **c == '#').count();
  let quote = r + 1 + hashes;
  if !starts(text, quote, "\"") {
    return None;
  }
  let closes = |at: &usize| text[*at] == '"' && text[at + 1..].iter().take_while(|c| **c == '#').count() >= hashes;
  Some((quote + 1..text.len()).find(closes).map_or(text.len(), |close| close + 1 + hashes))
}

fn string_end(text: &[char], start: usize) -> usize {
  let mut end = start + 1;
  while end < text.len() && text[end] != '"' {
    end += if text[end] == '\\' { 2 } else { 1 };
  }
  text.len().min(end + 1)
}

fn hex_digits(text: &[char], at: usize, most: usize) -> usize {
  text.get(at..).map_or(0, |rest| rest.iter().take(most).take_while(|c| c.is_ascii_hexdigit()).count())
}

fn char_end(text: &[char], start: usize) -> Option<usize> {
  let closes = |at: usize| starts(text, at, "'").then_some(at + 1);
  match *text.get(start + 1)? {
    | '\\' => {
      let code = start + 2;
      let hex = || (starts(text, code, "x") && hex_digits(text, code + 1, 2) == 2).then(|| closes(code + 3)).flatten();
      let unicode = || {
        let end = code + 2 + hex_digits(text, code + 2, 6);
        (starts(text, code, "u{") && end > code + 2 && starts(text, end, "}")).then(|| closes(end + 1)).flatten()
      };
      let simple = || text.get(code).filter(|c| **c != '\n').and_then(|_| closes(code + 1));
      hex().or_else(unicode).or_else(simple)
    },
    | '\'' | '\n' => None,
    | _ => closes(start + 2),
  }
}

/// Blanks out comments and the literals of strings and characters. Every place and every line stay.
pub fn mask(text: &[char]) -> Vec<char> {
  let mut masked = text.to_vec();
  let mut at = 0;
  while at < text.len() {
    let end = if starts(text, at, "//") {
      Some(find(text, at, '\n').unwrap_or(text.len()))
    } else if starts(text, at, "/*") {
      Some(block_comment_end(text, at))
    } else if let Some(end) = raw_string_end(text, at) {
      Some(end)
    } else if text[at] == '"' {
      Some(string_end(text, at))
    } else if text[at] == '\'' {
      char_end(text, at)
    } else {
      None
    };
    if let Some(end) = end {
      blank(&mut masked, at, end);
    }
    at = end.unwrap_or(at + 1);
  }
  masked
}
