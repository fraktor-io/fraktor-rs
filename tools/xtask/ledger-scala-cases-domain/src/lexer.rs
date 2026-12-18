// SPDX-License-Identifier: Apache-2.0
//! Comments, string literals and triple-quoted strings, removed or blanked before the
//! declarations are read.

use alloc::{format, string::String, vec::Vec};

use crate::{
  chars::{count, find, is_space, starts},
  keywords::after_triple,
};

/// The code of one line: `//` and `/* */` comments removed, string literals kept.
/// Returns the code and whether a block comment is still open at the end of the line.
pub(crate) fn strip_line(line: &[char], mut in_block: bool) -> (Vec<char>, bool) {
  let (mut out, mut i, mut in_string) = (Vec::new(), 0, false);
  while i < line.len() {
    if in_block {
      match find(line, "*/", i) {
        | None => return (out, true),
        | Some(end) => {
          i = end + 2;
          in_block = false;
          continue;
        },
      }
    }
    let ch = line[i];
    if in_string {
      if ch == '\\' && i + 1 < line.len() {
        out.extend_from_slice(&line[i..i + 2]);
        i += 2;
        continue;
      }
      in_string = ch != '"';
      out.push(ch);
      i += 1;
    } else if ch == '"' {
      in_string = true;
      out.push(ch);
      i += 1;
    } else if starts(line, i, "/*") {
      in_block = true;
      i += 2;
    } else if starts(line, i, "//") {
      break;
    } else {
      out.push(ch);
      i += 1;
    }
  }
  (out, in_block)
}

/// The text with the contents of every string literal removed (`"abc"` becomes `""`).
pub(crate) fn blank_strings(text: &[char]) -> Vec<char> {
  let (mut out, mut in_string, mut i) = (Vec::new(), false, 0);
  while i < text.len() {
    let ch = text[i];
    if in_string {
      if ch == '\\' {
        i += 2;
        continue;
      }
      if ch == '"' {
        in_string = false;
        out.push('"');
      }
    } else {
      if ch == '"' {
        in_string = true;
      }
      out.push(ch);
    }
    i += 1;
  }
  out
}

/// The end of the character literal `'x'` or `'\x'` that opens at `text[i]`, bounded by `end`.
fn char_literal(text: &[char], i: usize, end: usize) -> Option<usize> {
  let at = |k: usize| (k < end).then(|| text[k]);
  if at(i)? != '\'' {
    return None;
  }
  let close = match at(i + 1)? {
    | '\\' => {
      at(i + 2).filter(|c| *c != '\n')?;
      i + 3
    },
    | '\'' | '\n' => return None,
    | _ => i + 2,
  };
  (at(close)? == '\'').then_some(close + 1)
}

/// The index of the first character at or after `i` that is neither white space nor in a comment.
fn skip_blank_and_comments(text: &[char], mut i: usize) -> usize {
  while i < text.len() {
    if is_space(text[i]) {
      i += 1;
    } else if starts(text, i, "//") {
      i = find(text, "\n", i).unwrap_or(text.len());
    } else if starts(text, i, "/*") {
      i = find(text, "*/", i + 2).map_or(text.len(), |e| e + 2);
    } else {
      break;
    }
  }
  i
}

/// The index just past the plain string literal that opens at `text[i]`, bounded by `end`.
fn plain_string_end(text: &[char], i: usize, end: usize) -> usize {
  let mut j = i + 1;
  while j < end && text[j] != '"' && text[j] != '\n' {
    j += if text[j] == '\\' { 2 } else { 1 };
  }
  (j + 1).min(end)
}

/// Whether an interpolated expression `${` opened in `text[start..end]` is still open at `end`
/// (`$$` is a literal `$`). Then the triple quote at `end` is a string inside the expression.
fn open_interpolation(text: &[char], start: usize, end: usize) -> bool {
  let mut i = start;
  loop {
    let Some(dollar) = (i..end).find(|&k| text[k] == '$') else {
      return false;
    };
    i = dollar;
    if starts(text, i, "$$") {
      i += 2;
      continue;
    }
    if !starts(text, i, "${") {
      i += 1;
      continue;
    }
    let (mut depth, mut j) = (0i64, i + 1);
    while j < end {
      if text[j] == '"' {
        j = plain_string_end(text, j, end);
        continue;
      }
      if let Some(after) = char_literal(text, j, end) {
        j = after;
        continue;
      }
      depth += match text[j] {
        | '{' => 1,
        | '}' => -1,
        | _ => 0,
      };
      j += 1;
      if depth == 0 {
        break;
      }
    }
    if depth > 0 {
      return true;
    }
    i = j;
  }
}

/// The source with every triple-quoted string replaced by `""` and its line breaks.
pub(crate) struct Blanked {
  pub(crate) text: Vec<char>,
}

/// Blank the triple-quoted strings. One pass tells comments, character literals, plain strings
/// and triple-quoted strings apart, so a triple quote inside a comment or a plain string is not
/// a delimiter. Fails when a triple-quoted string is not closed, opens inside an interpolated
/// expression, or names a case or heading.
pub(crate) fn blank_triple_quoted(text: &[char]) -> Result<Blanked, String> {
  let (mut out, mut i) = (Vec::new(), 0);
  while i < text.len() {
    let end = if starts(text, i, "//") {
      find(text, "\n", i).unwrap_or(text.len())
    } else if starts(text, i, "/*") {
      find(text, "*/", i + 2).map_or(text.len(), |e| e + 2)
    } else if starts(text, i, "\"\"\"") {
      let line_no = count(&text[..i], '\n') + 1;
      let close = triple_close(text, i, line_no)?;
      out.extend_from_slice(&['"', '"']);
      out.extend(core::iter::repeat_n('\n', count(&text[i..close], '\n')));
      i = close + 3;
      continue;
    } else if text[i] == '"' {
      plain_string_end(text, i, text.len())
    } else if let Some(after) = char_literal(text, i, text.len()) {
      after
    } else {
      i + 1
    };
    out.extend_from_slice(&text[i..end]);
    i = end;
  }
  Ok(Blanked { text: out })
}

/// The index of the closing triple quote of the string that opens at `text[i]` (extra quotes
/// before it belong to the content), or why the string cannot be read.
fn triple_close(text: &[char], i: usize, line_no: usize) -> Result<usize, String> {
  let Some(mut close) = find(text, "\"\"\"", i + 3) else {
    return Err(format!("line {line_no}: a triple-quoted string that is not closed"));
  };
  while starts(text, close + 3, "\"") {
    close += 1;
  }
  let interpolated = i > 0 && (text[i - 1].is_alphanumeric() || matches!(text[i - 1], '_' | '$'));
  if interpolated && open_interpolation(text, i + 3, close) {
    return Err(format!("line {line_no}: a triple-quoted string inside an interpolated expression"));
  }
  if after_triple(text, skip_blank_and_comments(text, close + 3)) {
    return Err(format!("line {line_no}: a case or heading named by a triple-quoted string"));
  }
  Ok(close)
}
