// SPDX-License-Identifier: Apache-2.0
//! Character classes and slicing helpers with the meaning Python's `str` methods and `re`
//! classes give them, so the scanner reads a line the way the ledger always has. The classes
//! agree with Python on every code point Python's Unicode data assigns; a letter assigned only
//! in Rust's newer Unicode data counts as a word character here.

use alloc::vec::Vec;

use crate::python_alnum::NOT_PYTHON_ALNUM;

/// `str.isspace()` and the `\s` class: Unicode white space plus the separators U+001C..U+001F.
pub(crate) fn is_space(c: char) -> bool {
  c.is_whitespace() || matches!(c, '\x1c'..='\x1f')
}

/// `str.isalnum()`: Rust's alphanumeric class without the alphabetic marks and symbols Python
/// rejects.
pub(crate) fn is_alnum(c: char) -> bool {
  let code = u32::from(c);
  c.is_alphanumeric()
    && NOT_PYTHON_ALNUM
      .binary_search_by(|&(first, last)| {
        if last < code {
          core::cmp::Ordering::Less
        } else if first > code {
          core::cmp::Ordering::Greater
        } else {
          core::cmp::Ordering::Equal
        }
      })
      .is_err()
}

/// The `\w` class.
pub(crate) fn is_word(c: char) -> bool {
  is_alnum(c) || c == '_'
}

/// The `[A-Za-z_]` class.
pub(crate) fn is_ident_start(c: char) -> bool {
  c.is_ascii_alphabetic() || c == '_'
}

pub(crate) fn starts(s: &[char], i: usize, lit: &str) -> bool {
  lit.chars().enumerate().all(|(k, c)| s.get(i + k) == Some(&c))
}

pub(crate) fn skip_space(s: &[char], mut i: usize) -> usize {
  while s.get(i).is_some_and(|c| is_space(*c)) {
    i += 1;
  }
  i
}

pub(crate) fn find(s: &[char], pat: &str, from: usize) -> Option<usize> {
  (from..s.len()).find(|&i| starts(s, i, pat))
}

pub(crate) fn strip(s: &[char]) -> &[char] {
  rstrip(lstrip(s))
}

pub(crate) fn lstrip(s: &[char]) -> &[char] {
  &s[skip_space(s, 0)..]
}

fn rstrip(s: &[char]) -> &[char] {
  let mut end = s.len();
  while end > 0 && is_space(s[end - 1]) {
    end -= 1;
  }
  &s[..end]
}

fn is_line_break(c: char) -> bool {
  matches!(c, '\n' | '\r' | '\x0b' | '\x0c' | '\x1c' | '\x1d' | '\x1e' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

/// `str.splitlines()`: every line break above ends a line, `\r\n` counts once, and a final
/// break opens no empty line.
pub(crate) fn split_lines(text: &[char]) -> Vec<&[char]> {
  let mut lines = Vec::new();
  let (mut start, mut i) = (0, 0);
  while i < text.len() {
    if is_line_break(text[i]) {
      lines.push(&text[start..i]);
      i += if text[i] == '\r' && text.get(i + 1) == Some(&'\n') { 2 } else { 1 };
      start = i;
    } else {
      i += 1;
    }
  }
  if start < text.len() {
    lines.push(&text[start..]);
  }
  lines
}
