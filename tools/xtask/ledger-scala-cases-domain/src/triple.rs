// SPDX-License-Identifier: Apache-2.0
//! Triple-quoted strings, replaced across the whole file before it is split into lines.

use alloc::{collections::BTreeSet, format, string::String, vec::Vec};

use crate::{
  bound::{within_bound, StepsPerCharacter},
  chars::{is_alnum, is_space, is_word},
  keywords::HEADING_KEYWORDS,
};

/// The source with every triple-quoted string replaced by `""` and its line breaks, or why it
/// cannot be read: a triple-quoted string that is not closed, opens inside an interpolated
/// expression, or names a case or heading, or the pass would examine more characters than
/// `bound` allows for the file. One pass tells comments, character literals, plain
/// strings and triple-quoted strings apart, so a triple quote inside a comment or a plain string
/// is not a delimiter.
pub(crate) fn blank_triple_quoted(text: &[char], bound: StepsPerCharacter) -> Result<Blanked, String> {
  let mut reader = Reader { text, bound: bound.get(), steps: 0, exceeded: false };
  let blanked = reader.blank();
  if reader.exceeded {
    return Err(format!("the lexer examined more than {} characters per character of the file", bound.get()));
  }
  blanked
}

/// The source with every triple-quoted string replaced by `""` and its line breaks, and the
/// 1-based lines (counting `\n` only) where such a string opened.
pub(crate) struct Blanked {
  pub(crate) text:         Vec<char>,
  pub(crate) triple_lines: BTreeSet<usize>,
}

struct Reader<'a> {
  text:     &'a [char],
  bound:    usize,
  steps:    usize,
  exceeded: bool,
}

impl Reader<'_> {
  /// The character at `i`, counted as one examination. Past the bound every examination reads
  /// as the end of the file, so every loop ends.
  fn at(&mut self, i: usize) -> Option<char> {
    if self.exceeded {
      return None;
    }
    self.steps += 1;
    if !within_bound(self.steps, self.text.len(), self.bound) {
      self.exceeded = true;
      return None;
    }
    self.text.get(i).copied()
  }

  fn starts(&mut self, i: usize, lit: &str) -> bool {
    lit.chars().enumerate().all(|(k, c)| self.at(i + k) == Some(c))
  }

  fn find(&mut self, pat: &str, from: usize) -> Option<usize> {
    let mut k = from;
    loop {
      if self.starts(k, pat) {
        return Some(k);
      }
      self.at(k)?;
      k += 1;
    }
  }

  /// The line breaks in `text[from..to]`, each counted as one examination.
  fn line_breaks(&mut self, from: usize, to: usize) -> usize {
    (from..to).filter(|&k| self.at(k) == Some('\n')).count()
  }

  fn blank(&mut self) -> Result<Blanked, String> {
    let len = self.text.len();
    // The line breaks before `counted`, carried forward so each one is counted once.
    let (mut out, mut i, mut counted, mut breaks) = (Vec::new(), 0, 0, 0);
    let mut triple_lines = BTreeSet::new();
    while i < len {
      let end = match self.at(i) {
        | Some('/') if self.at(i + 1) == Some('/') => self.find("\n", i).unwrap_or(len),
        | Some('/') if self.at(i + 1) == Some('*') => self.find("*/", i + 2).map_or(len, |e| e + 2),
        | Some('"') if self.starts(i + 1, "\"\"") => {
          breaks += self.line_breaks(counted, i);
          let close = self.triple_close(i, breaks + 1)?;
          triple_lines.insert(breaks + 1);
          let inner = self.line_breaks(i, close);
          (counted, breaks) = (close, breaks + inner);
          out.extend_from_slice(&['"', '"']);
          out.extend(core::iter::repeat_n('\n', inner));
          i = close + 3;
          continue;
        },
        | Some('"') => self.plain_string_end(i, len),
        | Some('\'') => self.char_literal(i, len).unwrap_or(i + 1),
        | Some(_) => i + 1,
        | None => len,
      };
      out.extend_from_slice(&self.text[i..end.min(len)]);
      i = end;
    }
    Ok(Blanked { text: out, triple_lines })
  }

  /// The index of the closing triple quote of the string that opens at `i` (extra quotes before
  /// it belong to the content), or why the string cannot be read.
  fn triple_close(&mut self, i: usize, line_no: usize) -> Result<usize, String> {
    let Some(mut close) = self.find("\"\"\"", i + 3) else {
      return Err(format!("line {line_no}: a triple-quoted string that is not closed"));
    };
    while self.at(close + 3) == Some('"') {
      close += 1;
    }
    let before = i.checked_sub(1).and_then(|k| self.at(k));
    let interpolated = before.is_some_and(|c| is_alnum(c) || matches!(c, '_' | '$'));
    if interpolated && self.open_interpolation(i + 3, close) {
      return Err(format!("line {line_no}: a triple-quoted string inside an interpolated expression"));
    }
    let next = self.skip_blank_and_comments(close + 3);
    if self.after_triple(next) {
      return Err(format!("line {line_no}: a case or heading named by a triple-quoted string"));
    }
    Ok(close)
  }

  /// The end of the character literal `'x'` or `'\x'` that opens at `i`, bounded by `end`.
  fn char_literal(&mut self, i: usize, end: usize) -> Option<usize> {
    let mut at = |k: usize| if k < end { self.at(k) } else { None };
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

  /// The index just past the plain string literal that opens at `i`, bounded by `end`.
  fn plain_string_end(&mut self, i: usize, end: usize) -> usize {
    let mut j = i + 1;
    while j < end {
      match self.at(j) {
        | Some('"' | '\n') | None => break,
        | Some('\\') => j += 2,
        | Some(_) => j += 1,
      }
    }
    (j + 1).min(end)
  }

  /// The index of the first character at or after `i` that is neither white space nor in a
  /// comment.
  fn skip_blank_and_comments(&mut self, mut i: usize) -> usize {
    let len = self.text.len();
    loop {
      match self.at(i) {
        | Some(c) if is_space(c) => i += 1,
        | Some('/') if self.at(i + 1) == Some('/') => i = self.find("\n", i).unwrap_or(len),
        | Some('/') if self.at(i + 1) == Some('*') => i = self.find("*/", i + 2).map_or(len, |e| e + 2),
        | _ => return i,
      }
    }
  }

  /// Whether an interpolated expression `${` opened in `text[start..end]` is still open at `end`
  /// (`$$` is a literal `$`). Then the triple quote at `end` is a string inside the expression.
  fn open_interpolation(&mut self, start: usize, end: usize) -> bool {
    let mut i = start;
    loop {
      let Some(dollar) = (i..end).find(|&k| self.at(k) == Some('$')) else {
        return false;
      };
      i = dollar;
      match self.at(i + 1) {
        | Some('$') => {
          i += 2;
          continue;
        },
        | Some('{') => {},
        | _ => {
          i += 1;
          continue;
        },
      }
      let (mut depth, mut j) = (0i64, i + 1);
      while j < end {
        match self.at(j) {
          | Some('"') => {
            j = self.plain_string_end(j, end);
            continue;
          },
          | Some('\'') => {
            if let Some(after) = self.char_literal(j, end) {
              j = after;
              continue;
            }
          },
          | Some('{') => depth += 1,
          | Some('}') => depth -= 1,
          | _ => {},
        }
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

  /// `taggedAs\b|(in|ignore)\b|(must|should|when|can)\s*\{` at `i`: what may follow a case name.
  fn after_triple(&mut self, i: usize) -> bool {
    let word = |r: &mut Self, w: &str| r.starts(i, w) && !r.at(i + w.chars().count()).is_some_and(is_word);
    if ["taggedAs", "in", "ignore"].iter().any(|w| word(self, w)) {
      return true;
    }
    HEADING_KEYWORDS.iter().any(|kw| {
      if !self.starts(i, kw) {
        return false;
      }
      let mut k = i + kw.len();
      while self.at(k).is_some_and(is_space) {
        k += 1;
      }
      self.at(k) == Some('{')
    })
  }
}
